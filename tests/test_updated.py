import json
import os
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pandas as pd
import requests

from updated import (
    CI_BASE_URL,
    OWM_BASE_URL,
    CollectionSession,
    extract_carbon_data,
    fetch_carbon_snapshot,
    fetch_history_forecasts,
    fetch_from_api,
    fetch_current_weather,
    load_regions,
    main,
    normalise_database_records,
    normalise_dataset,
    process_city_data,
    validate_city_record,
    write_database_snapshot,
    write_outputs,
)


class CarbonDataTests(unittest.TestCase):
    def test_weekly_recovery_requests_exact_completed_slots_once(self):
        now = datetime(2026, 12, 30, 17, 13, tzinfo=timezone.utc)
        with patch("updated.fetch_from_api", return_value=None) as fetch:
            fetch_history_forecasts(None, {7}, now, 7)
        batches = [json.loads(call.args[2]["filters"])["datetime"] for call in fetch.call_args_list]
        self.assertEqual([len(batch) for batch in batches], [48] * 7)
        expected = {datetime(2026, 12, 30, 17) - timedelta(minutes=30 * i) for i in range(1, 337)}
        self.assertEqual({datetime.fromisoformat(t) for batch in batches for t in batch}, expected)

    def test_recovery_rejects_unbounded_window_before_network_access(self):
        with patch("updated.fetch_from_api") as fetch:
            for days in (0, 8):
                with self.assertRaises(ValueError):
                    fetch_history_forecasts(None, {7}, datetime.now(timezone.utc), days)
            fetch.assert_not_called()

    def test_bulk_and_portal_share_an_interval_and_exclude_aggregates(self):
        now = datetime(2026, 8, 24, 0, 13, tzinfo=timezone.utc)
        bulk = {"data": [{"from": "2026-08-23T23:30Z", "regions": [
            {"regionid": 5, "shortname": "Yorkshire", "intensity": {"forecast": 0, "index": "very low"}},
            {"regionid": 15, "shortname": "England", "intensity": {"forecast": 120, "index": "low"}},
        ]}]}
        portal = {"success": True, "result": {"records": [
            {"datetime": "2026-08-24T00:00:00", "London": 250},
            {"datetime": "2026-08-23T23:30:00", "Yorkshire": 20, "London": 90},
            {"datetime": "2026-08-23T23:00:00", "London": 80},
        ]}}
        with patch("updated.fetch_from_api", side_effect=[bulk, portal]) as fetch:
            readings, forecasts = fetch_carbon_snapshot(None, {5, 13}, now, recover_history=True)
        self.assertEqual(fetch.call_count, 2)
        self.assertEqual(len(json.loads(fetch.call_args.args[2]["filters"])["datetime"]), 48)
        self.assertEqual(set(readings), {5, 13})
        self.assertEqual(readings[5]["carbon_intensity"], 0)
        self.assertEqual(readings[5]["carbon_feed"], "neso_bulk")
        self.assertEqual(readings[13]["carbon_intensity"], 90)
        self.assertEqual(readings[13]["carbon_feed"], "neso_portal")
        self.assertEqual(readings[13]["carbon_value_type"], "forecast")
        self.assertEqual(readings[13]["carbon_datetime"], readings[5]["carbon_datetime"])
        self.assertEqual(len(forecasts), 3)

    def test_portal_outage_uses_per_region_then_one_national_request(self):
        now = datetime(2026, 8, 24, 0, 13, tzinfo=timezone.utc)
        observation = {"from": "2026-08-23T23:30Z", "intensity": {"forecast": 30, "index": "low"}}
        regional = {"data": [{"regionid": 5, "shortname": "Yorkshire", "data": [observation]}]}
        with patch("updated.fetch_from_api", side_effect=[None, None, regional, None, None, {"data": [observation]}]) as fetch:
            readings, forecasts = fetch_carbon_snapshot(None, {5, 6, 7}, now)
        self.assertEqual(fetch.call_count, 6)
        self.assertEqual(readings[5]["carbon_feed"], "neso_region")
        self.assertEqual(readings[6]["carbon_feed"], "neso_national")
        self.assertEqual(readings[7]["carbon_source"], "national_fallback")
        self.assertEqual(forecasts, {})

    def test_stale_future_and_invalid_forecasts_cannot_publish(self):
        now = datetime(2026, 8, 24, 0, 13, tzinfo=timezone.utc)
        stale = {"data": [{"from": "2026-08-23T23:00Z", "intensity": {"actual": 50, "index": "low"}}]}
        portal = {"success": True, "result": {"records": [
            {"datetime": "2026-08-24T00:30:00", "London": 100},
            {"datetime": "2026-08-23T23:30:00", "London": -1},
            {"datetime": "2026-08-23T23:00:00", "London": 80},
        ]}}
        with patch("updated.fetch_from_api", side_effect=[None, portal, None, stale]):
            readings, forecasts = fetch_carbon_snapshot(None, {13}, now)
        self.assertEqual(readings, {})
        self.assertEqual(forecasts, {(13, now.replace(minute=0) - timedelta(hours=1)): 80})

    def test_extracts_nested_regional_response(self):
        response = {
            "data": [{
                "dnoregion": "UKPN London",
                "data": [{
                    "from": "2026-08-24T00:00Z",
                    "intensity": {"forecast": 165, "index": "moderate"},
                    "generationmix": [{"fuel": "wind", "perc": 6.1}],
                }],
            }]
        }

        result = extract_carbon_data(response)

        self.assertEqual(result["region_name"], "UKPN London")
        self.assertEqual(result["carbon_intensity"], 165)
        self.assertEqual(result["carbon_value_type"], "forecast")
        self.assertEqual(result["carbon_index"], "moderate")
        self.assertEqual(result["gen_mix_wind"], 6.1)

    def test_extracts_national_response(self):
        response = {
            "data": [{
                "from": "2026-08-24T00:00Z",
                "intensity": {"actual": 140, "forecast": 145, "index": "low"},
            }]
        }

        result = extract_carbon_data(response)

        self.assertEqual(result["region_name"], "National")
        self.assertEqual(result["carbon_intensity"], 140)
        self.assertEqual(result["carbon_forecast"], 145)
        self.assertEqual(result["carbon_value_type"], "actual")

    def test_preserves_zero_actual_value(self):
        result = extract_carbon_data({"data": [{"intensity": {"actual": 0, "forecast": 30}}]})

        self.assertEqual(result["carbon_intensity"], 0)
        self.assertEqual(result["carbon_value_type"], "actual")

    def test_national_fallback_preserves_both_provenance_fields(self):
        weather = {
            "name": "Leeds", "main": {"temp": 12, "humidity": 60},
            "weather": [{"description": "cloudy"}], "wind": {"speed": 4},
            "coord": {"lat": 53.8, "lon": -1.55}, "dt": 1_700_000_000,
        }
        air = {"list": [{"main": {"aqi": 1}, "components": {}}]}
        national = {"data": [{
            "from": "2026-08-24T00:00Z",
            "intensity": {"forecast": 135, "actual": None, "index": "low"},
        }]}
        with (
            patch("updated.fetch_current_weather", return_value=weather),
            patch("updated.fetch_air_pollution", return_value=air),
            patch("updated.fetch_bulk_carbon", return_value={}),
            patch("updated.fetch_portal_forecasts", return_value={}),
            patch("updated.fetch_regional_carbon_intensity", return_value=None),
            patch("updated.fetch_national_carbon_intensity", return_value=national),
        ):
            record = process_city_data(None, "Leeds", 5, "test-key", "2026-08-24T00:01Z", "run-1")

        self.assertEqual(record["region_id"], 5)
        self.assertEqual(record["region_name"], "National (Fallback)")
        self.assertEqual(record["carbon_source"], "national_fallback")
        self.assertEqual(record["carbon_value_type"], "forecast")

    def test_rejects_response_without_an_intensity(self):
        self.assertEqual(extract_carbon_data({"data": [{"data": [{}]}]}), {})


class DatasetTests(unittest.TestCase):
    def test_normalisation_keeps_a_stable_schema(self):
        data = normalise_dataset(pd.DataFrame([{"city": "London", "temperature": 20}]))

        self.assertEqual(data.loc[0, "city"], "London")
        self.assertIn("gen_mix_wind", data.columns)
        self.assertIn("data_collected_at", data.columns)

    def test_latest_snapshot_replaces_old_data_and_history_is_deduplicated(self):
        with TemporaryDirectory() as directory:
            latest_file = Path(directory) / "latest.csv"
            history_file = Path(directory) / "history.csv"
            pd.DataFrame([{"city": "Old city", "temperature": 1}]).to_csv(latest_file, index=False)
            snapshot = pd.DataFrame([
                {"city": "London", "temperature": 20, "collection_run_id": "run-1"},
                {"city": "Leeds", "temperature": 19, "collection_run_id": "run-1"},
            ])

            write_outputs(snapshot, latest_file, history_file)
            write_outputs(snapshot, latest_file, history_file)

            latest = pd.read_csv(latest_file)
            history = pd.read_csv(history_file)
            self.assertEqual(latest["city"].tolist(), ["London", "Leeds"])
            self.assertEqual(len(history), 3)
            self.assertEqual(history["city"].tolist().count("London"), 1)

    def test_database_records_preserve_schema_and_replace_missing_values(self):
        records = normalise_database_records(pd.DataFrame([{"city": "London", "temperature": 20}]))

        self.assertEqual(records[0]["city"], "London")
        self.assertEqual(records[0]["temperature"], 20)
        self.assertIsNone(records[0]["carbon_intensity"])
        self.assertIsNone(records[0]["carbon_value_type"])

    def test_database_writer_runs_schema_and_upserts_all_rows(self):
        class Cursor:
            def __init__(self):
                self.executed = []
                self.batches = []

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def execute(self, query):
                self.executed.append(query)

            def executemany(self, query, records):
                self.batches.append((query, list(records)))

        class Connection:
            def __init__(self):
                self.cursor_instance = Cursor()

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def cursor(self):
                return self.cursor_instance

        connection = Connection()
        with TemporaryDirectory() as directory:
            schema = Path(directory) / "schema.sql"
            schema.write_text("SELECT 1;", encoding="utf-8")
            write_database_snapshot(
                pd.DataFrame([{
                    "city": "London", "collection_run_id": "ba9a37d0-f70b-49ca-8f43-b92b321e29e8",
                    "data_collected_at": "2026-08-24T01:16:03+00:00", "temperature": 20,
                }]),
                "postgresql://example.invalid/postgres",
                connect=lambda _: connection,
                schema_filename=schema,
                initialize_schema=True,
            )

        self.assertEqual(connection.cursor_instance.executed, ["SELECT 1;"])
        self.assertEqual(len(connection.cursor_instance.batches), 2)
        self.assertEqual(connection.cursor_instance.batches[0][1][0]["city"], "London")


class ConfigurationAndQualityTests(unittest.TestCase):
    def test_default_regions_configuration_is_valid(self):
        regions = load_regions()

        self.assertEqual(len(regions), 30)
        self.assertEqual(regions[0], (1, "Inverness"))
        self.assertEqual({region for region, _ in regions}, set(range(1, 15)))
        by_city = {city: region for region, city in regions}
        self.assertEqual(by_city["Leeds"], by_city["Sheffield"])
        self.assertEqual(by_city["Glasgow"], by_city["Edinburgh"])
        self.assertEqual(by_city["Swansea"], by_city["Cardiff"])
        self.assertEqual(by_city["York"], 4)
        self.assertEqual(by_city["Hull"], 5)
        self.assertEqual(by_city["Wrexham"], 6)

    def test_planner_uses_the_same_city_mapping_as_the_collector(self):
        page = Path(__file__).resolve().parents[1] / "docs" / "index.html"
        region_data = page.read_text(encoding="utf-8").split("const regions = ", 1)[1].split(";", 1)[0]
        planner = [(region, city) for region, _, cities in json.loads(region_data) for city in cities]
        self.assertCountEqual(planner, load_regions())

    def test_city_coordinates_are_optional_but_must_be_valid_pairs(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "regions.csv"
            path.write_text("region_id,city\n5,Leeds\n")
            self.assertEqual(load_regions(path, include_coordinates=True), [(5, "Leeds", None)])
            for columns, values in (("latitude", "53"), ("latitude,longitude", "53,"), ("latitude,longitude", "91,0")):
                with self.subTest(values=values):
                    path.write_text(f"region_id,city,{columns}\n5,Leeds,{values}\n")
                    with self.assertRaisesRegex(RuntimeError, "latitude|coordinates"):
                        load_regions(path)

    def test_weather_uses_coordinates_for_configured_cities_and_names_for_legacy_files(self):
        with patch("updated.fetch_from_api") as fetch:
            fetch_current_weather(None, "York", "test-key", (53.95862, -1.08262))
            self.assertEqual(fetch.call_args.args[2], {
                "lat": 53.95862, "lon": -1.08262, "units": "metric", "appid": "test-key",
            })
            fetch_current_weather(None, "York", "test-key")
            self.assertEqual(fetch.call_args.args[2]["q"], "York,GB")

    def test_rejects_aggregate_region_and_duplicate_city(self):
        for rows, message in (
            ("15,Leeds\n", "grid region ID"),
            ("5,Leeds\n5, leeds \n", "duplicate cities"),
        ):
            with self.subTest(rows=rows), TemporaryDirectory() as directory:
                regions_file = Path(directory) / "regions.csv"
                regions_file.write_text(f"region_id,city\n{rows}")

                with self.assertRaisesRegex(RuntimeError, message):
                    load_regions(regions_file)

    def test_rejects_invalid_data_quality_record(self):
        errors = validate_city_record({"city": "London", "temperature": 999})

        self.assertIn("invalid temperature", errors)
        self.assertIn("missing carbon_intensity", errors)

    def test_missing_key_fails_fast_and_writes_a_safe_summary(self):
        with TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True):
            latest = Path(directory) / "latest.csv"
            history = Path(directory) / "history.csv"
            summary = Path(directory) / "summary.json"

            self.assertFalse(main(latest, history, summary))

            payload = json.loads(summary.read_text())
            self.assertEqual(payload["status"], "failed")
            self.assertEqual(payload["failure_stage"], "authentication")
            self.assertEqual(payload["collected_cities"], 0)
            self.assertEqual(payload["national_fallback_cities"], 0)
            self.assertFalse(payload["database_published"])
            self.assertGreaterEqual(payload["duration_seconds"], 0)
            self.assertFalse(latest.exists())
            self.assertFalse(history.exists())

    def test_refresh_report_distinguishes_collection_from_a_database_failure(self):
        for database_failed in (False, True):
            with (
                self.subTest(database_failed=database_failed),
                TemporaryDirectory() as directory,
                patch("updated.load_regions", return_value=[(5, "Leeds", None)]),
                patch("updated.get_owm_api_key", return_value="test-key"),
                patch("updated.validate_owm_api_key"),
                patch("updated.fetch_carbon_snapshot", return_value=({5: {}}, {})),
                patch("updated.process_city_data", return_value={"city": "Leeds", "carbon_source": "national_fallback"}),
                patch("updated.write_database_snapshot", return_value=0,
                      side_effect=RuntimeError("test") if database_failed else None),
            ):
                latest = Path(directory) / "latest.csv"
                summary = Path(directory) / "summary.json"
                latest.write_text("previous snapshot")

                self.assertEqual(
                    main(latest, None, summary, database_url="postgresql://example.invalid/postgres"),
                    not database_failed,
                )

                report = json.loads(summary.read_text())
                self.assertEqual(report["national_fallback_cities"], 1)
                self.assertEqual(report["collected_cities"], 1)
                self.assertEqual(report["database_published"], not database_failed)
                self.assertEqual(report["failure_stage"], "database" if database_failed else None)
                if database_failed:
                    self.assertEqual(latest.read_text(), "previous snapshot")


    def test_total_carbon_outage_preserves_previous_snapshot(self):
        with (
            TemporaryDirectory() as directory,
            patch("updated.get_owm_api_key", return_value="test-key"),
            patch("updated.validate_owm_api_key"),
            patch("updated.fetch_carbon_snapshot", return_value=({}, {})),
            patch("updated.process_city_data") as collect,
            patch("updated.write_database_snapshot") as publish,
        ):
            latest = Path(directory) / "latest.csv"
            summary = Path(directory) / "summary.json"
            latest.write_text("previous snapshot")
            self.assertFalse(main(latest, None, summary, database_url="postgresql://example.invalid/postgres"))
            self.assertEqual(json.loads(summary.read_text())["failure_stage"], "carbon")
            self.assertEqual(latest.read_text(), "previous snapshot")
            collect.assert_not_called()
            publish.assert_not_called()


class RequestLoggingTests(unittest.TestCase):
    def test_failed_request_log_does_not_include_query_parameters(self):
        class UnauthorizedResponse:
            status_code = 401

            def raise_for_status(self):
                raise requests.HTTPError("401 for https://example.test/weather?appid=secret")

        class Session:
            def get(self, *args, **kwargs):
                return UnauthorizedResponse()

        with self.assertLogs(level="ERROR") as logs:
            self.assertIsNone(fetch_from_api(Session(), "https://example.test/weather", {"appid": "secret"}))

        output = "\n".join(logs.output)
        self.assertIn("HTTP 401", output)
        self.assertNotIn("secret", output)
        self.assertNotIn("appid", output)


class ApiRetryTests(unittest.TestCase):
    def test_weather_pacing_includes_retries_and_excludes_carbon(self):
        clock = [0.0]
        calls = []

        def advance(seconds):
            clock[0] += seconds

        def send(url, **kwargs):
            calls.append((url, clock[0]))
            response = requests.Response()
            response.status_code = 503 if len(calls) == 1 else 200
            response._content = b"{}"
            return response

        with (
            patch("updated.time.monotonic", side_effect=lambda: clock[0]),
            patch("updated.time.sleep", side_effect=advance),
            patch("requests.Session.get", side_effect=send),
            CollectionSession() as session,
            self.assertLogs(level="WARNING"),
        ):
            fetch_from_api(session, f"{OWM_BASE_URL}/weather", sleep=advance)
            session.get(f"{CI_BASE_URL}/regional")
            for _ in range(59):
                session.get(f"{OWM_BASE_URL}/air_pollution")

        weather_times = [when for url, when in calls if url.startswith(OWM_BASE_URL)]
        self.assertEqual(len(weather_times), 61)
        self.assertEqual(calls[2][1], weather_times[1])
        self.assertGreaterEqual(weather_times[-1] - weather_times[0], 60)
        self.assertTrue(all(b - a >= 1 for a, b in zip(weather_times, weather_times[1:])))

    def test_retries_transient_failure_with_exponential_backoff(self):
        class UnavailableResponse:
            status_code = 503

            def raise_for_status(self):
                raise requests.HTTPError("service unavailable")

        class SuccessfulResponse:
            status_code = 200

            def raise_for_status(self):
                return None

            def json(self):
                return {"ok": True}

        class Session:
            def __init__(self):
                self.responses = [UnavailableResponse(), SuccessfulResponse()]

            def get(self, *args, **kwargs):
                return self.responses.pop(0)

        delays = []
        with self.assertLogs(level="WARNING"):
            result = fetch_from_api(
                Session(), "https://example.test/status", max_attempts=3, backoff_seconds=0.25, sleep=delays.append
            )

        self.assertEqual(result, {"ok": True})
        self.assertEqual(delays, [0.25])


if __name__ == "__main__":
    unittest.main()
