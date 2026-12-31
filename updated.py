"""Collect UK weather, air-quality, and carbon-intensity data for Tableau."""

import argparse
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import uuid4

import pandas as pd
import requests


logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

OWM_BASE_URL = "https://api.openweathermap.org/data/2.5"
CI_BASE_URL = "https://api.carbonintensity.org.uk"
PORTAL_URL = "https://api.neso.energy/api/3/action/datastore_search"
PORTAL_RESOURCE_ID = "c16b0e19-c02a-44a8-ba05-4db2c0545a2a"
# The portal uses column names instead of the Carbon Intensity API's region IDs.
PORTAL_REGIONS = {
    1: "North Scotland", 2: "South Scotland", 3: "North West England",
    4: "North East England", 5: "Yorkshire", 6: "North Wales and Merseyside",
    7: "South Wales", 8: "West Midlands", 9: "East Midlands", 10: "East England",
    11: "South West England", 12: "South England", 13: "London", 14: "South East England",
}
HALF_HOUR = timedelta(minutes=30)
RECOVERY_INTERVALS = 48
MAX_RECOVERY_DAYS = 7
DEFAULT_LATEST_FILE = "weather_data.csv"
DEFAULT_HISTORY_FILE = "weather_history.csv"
DEFAULT_SUMMARY_FILE = "refresh_summary.json"
DEFAULT_REGIONS_FILE = Path(__file__).with_name("regions.csv")
DEFAULT_DATABASE_SCHEMA_FILE = Path(__file__).with_name("supabase") / "schema.sql"
SCHEMA_VERSION = "2.2"
MAX_API_ATTEMPTS = 3
OWM_REQUEST_SPACING = 1.1
RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})

GENERATION_FUELS = ("biomass", "coal", "imports", "gas", "nuclear", "other", "hydro", "solar", "wind")
OUTPUT_COLUMNS = (
    "city", "temperature", "weather_description", "humidity", "wind_speed",
    "weather_datetime", "latitude", "longitude", "region_id", "region_name",
    "carbon_intensity", "carbon_forecast", "carbon_average", "carbon_datetime",
    "carbon_index", "air_quality_index", "air_co", "air_no2", "air_o3", "air_so2",
    *(f"gen_mix_{fuel}" for fuel in GENERATION_FUELS), "data_collected_at", "collection_run_id",
    "schema_version", "data_quality_status", "weather_source", "air_quality_source", "carbon_source",
    "carbon_value_type", "carbon_feed",
)


def get_owm_api_key():
    """Read the OpenWeatherMap key without ever persisting it in source code."""
    api_key = os.environ.get("OWM_API_KEY")
    if not api_key:
        raise RuntimeError("OWM_API_KEY is required. Copy .env.example and set it in your shell.")
    return api_key


def load_regions(filename=DEFAULT_REGIONS_FILE, *, include_coordinates=False):
    """Load and validate the configurable city-to-carbon-region mapping."""
    try:
        regions = pd.read_csv(filename, dtype={"region_id": "Int64", "city": "string"})
    except (OSError, ValueError) as error:
        raise RuntimeError(f"Unable to read regions configuration {filename}: {error}") from error

    required_columns = {"region_id", "city"}
    if not required_columns.issubset(regions.columns) or regions.empty:
        raise RuntimeError("Regions configuration must contain non-empty region_id and city columns.")
    regions["city"] = regions["city"].str.strip()
    if regions["region_id"].isna().any() or regions["city"].isna().any() or regions["city"].eq("").any():
        raise RuntimeError("Regions configuration contains missing values.")
    if not regions["region_id"].between(1, 14).all():
        raise RuntimeError("Each city must use a NESO grid region ID from 1 to 14.")
    if regions["city"].str.casefold().duplicated().any():
        raise RuntimeError("Regions configuration contains duplicate cities.")

    coordinates = {}
    fields = {"latitude", "longitude"}
    if fields.intersection(regions.columns):
        if not fields.issubset(regions.columns):
            raise RuntimeError("Provide both latitude and longitude for each city.")
        lat = pd.to_numeric(regions["latitude"], errors="coerce")
        lon = pd.to_numeric(regions["longitude"], errors="coerce")
        if not (lat.between(-90, 90) & lon.between(-180, 180)).all():
            raise RuntimeError("Regions configuration contains invalid coordinates.")
        coordinates = dict(zip(regions["city"], zip(lat, lon)))

    mapping = [(int(row.region_id), str(row.city)) for row in regions.itertuples(index=False)]
    if include_coordinates:
        return [(region, city, coordinates.get(city)) for region, city in mapping]
    return mapping


class CollectionSession(requests.Session):
    """Space every OpenWeatherMap request, including authentication and retries."""

    def __init__(self):
        super().__init__()
        self.next_weather_request = 0.0

    def get(self, url, **kwargs):
        if url.startswith(f"{OWM_BASE_URL}/"):
            delay = self.next_weather_request - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            self.next_weather_request = time.monotonic() + OWM_REQUEST_SPACING
        return super().get(url, **kwargs)


def fetch_from_api(session, url, params=None, max_attempts=MAX_API_ATTEMPTS, backoff_seconds=1, sleep=time.sleep):
    """Return API JSON with bounded retries for temporary failures.

    URLs are logged without query parameters so secret API keys are never written to logs.
    Authentication and invalid-request failures are deliberately not retried.
    """
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")

    for attempt in range(1, max_attempts + 1):
        response = None
        try:
            response = session.get(url, params=params, timeout=15)
            response.raise_for_status()
            return response.json()
        except (requests.exceptions.RequestException, ValueError) as error:
            status_code = getattr(response, "status_code", None)
            status = f"HTTP {status_code}" if status_code is not None else type(error).__name__
            is_request_error = isinstance(error, requests.exceptions.RequestException)
            is_retryable = is_request_error and (status_code is None or status_code in RETRYABLE_STATUS_CODES)
            if is_retryable and attempt < max_attempts:
                delay = backoff_seconds * (2 ** (attempt - 1))
                logging.warning(
                    "API request failed for %s: %s; retrying in %ss (%d/%d).",
                    url, status, delay, attempt, max_attempts,
                )
                sleep(delay)
                continue
            logging.error("API request failed for %s: %s", url, status)
            return None


def fetch_current_weather(session, city, api_key, coordinates=None):
    params = {"appid": api_key, "units": "metric"}
    if coordinates is None:
        params["q"] = f"{city},GB"
    else:
        params["lat"], params["lon"] = coordinates
    return fetch_from_api(
        session,
        f"{OWM_BASE_URL}/weather",
        params,
    )


def validate_owm_api_key(session, api_key, city="London", coordinates=None):
    """Confirm OpenWeatherMap access once before starting a full refresh."""
    if not fetch_current_weather(session, city, api_key, coordinates):
        raise RuntimeError("OpenWeatherMap authentication or connectivity check failed; refresh cancelled.")


def fetch_air_pollution(session, latitude, longitude, api_key):
    return fetch_from_api(
        session,
        f"{OWM_BASE_URL}/air_pollution",
        {"lat": latitude, "lon": longitude, "appid": api_key},
    )


def fetch_regional_carbon_intensity(session, region_id):
    return fetch_from_api(session, f"{CI_BASE_URL}/regional/regionid/{region_id}")


def fetch_national_carbon_intensity(session):
    return fetch_from_api(session, f"{CI_BASE_URL}/intensity")


def extract_carbon_data(carbon_api_response):
    """Normalize regional and national Carbon Intensity API response shapes.

    Regional responses wrap the observation inside
    ``data[0]["data"][0]``; national responses expose it at ``data[0]``.
    """
    if not isinstance(carbon_api_response, dict):
        return {}
    records = carbon_api_response.get("data")
    if not isinstance(records, list) or not records or not isinstance(records[0], dict):
        return {}

    wrapper = records[0]
    nested_records = wrapper.get("data")
    observation = nested_records[0] if isinstance(nested_records, list) and nested_records else wrapper
    if not isinstance(observation, dict):
        return {}

    intensity = observation.get("intensity")
    if not isinstance(intensity, dict):
        return {}
    forecast = intensity.get("forecast")
    actual = intensity.get("actual")
    carbon_intensity = actual if actual is not None else forecast
    if carbon_intensity is None:
        return {}

    region_name = wrapper.get("dnoregion") or wrapper.get("shortname") or "National"
    mix = observation.get("generationmix")
    generation_mix = {
        f"gen_mix_{item['fuel']}": item.get("perc")
        for item in (mix if isinstance(mix, list) else [])
        if isinstance(item, dict) and item.get("fuel")
    }
    return {
        "region_name": region_name,
        "carbon_datetime": observation.get("from"),
        "carbon_intensity": carbon_intensity,
        "carbon_forecast": forecast,
        "carbon_value_type": "actual" if actual is not None else "forecast",
        "carbon_index": intensity.get("index"),
        **generation_mix,
    }


def valid_intensity(value):
    return type(value) in (int, float) and 0 <= value <= 2_000


def current_carbon(response, now):
    """Accept a current or recently completed UTC half-hour from the API."""
    reading = extract_carbon_data(response)
    if not valid_intensity(reading.get("carbon_intensity")) or not reading.get("carbon_index"):
        return None
    try:
        start = datetime.fromisoformat(reading["carbon_datetime"])
    except (TypeError, ValueError):
        return None
    if start.tzinfo is None or not timedelta() <= now - start <= 2 * HALF_HOUR:
        return None
    if start.minute % 30 or start.second or start.microsecond:
        return None
    reading["carbon_datetime"] = start.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")
    return reading


def fetch_bulk_carbon(session, region_ids, now):
    """Read all configured regions from a single interval, excluding country aggregates."""
    response = fetch_from_api(session, f"{CI_BASE_URL}/regional")
    intervals = response.get("data") if isinstance(response, dict) else None
    if not isinstance(intervals, list) or not intervals or not isinstance(intervals[0], dict):
        return {}
    interval = intervals[0]
    readings = {}
    regions = interval.get("regions")
    if not isinstance(regions, list):
        return {}
    for region in regions:
        if not isinstance(region, dict) or type(region.get("regionid")) is not int or region["regionid"] not in region_ids:
            continue
        reading = current_carbon({"data": [{**region, "from": interval.get("from")}]}, now)
        if reading and reading["region_name"] != "National":
            readings[region["regionid"]] = {**reading, "carbon_feed": "neso_bulk", "carbon_source": "regional"}
    return readings


def fetch_portal_forecasts(session, region_ids, now, intervals):
    """Request exact completed UTC slots. The portal also publishes future forecasts."""
    boundary = now.replace(minute=now.minute // 30 * 30, second=0, microsecond=0)
    slots = {
        (boundary - HALF_HOUR * i).strftime("%Y-%m-%dT%H:%M:%S"): boundary - HALF_HOUR * i
        for i in range(1, intervals + 1)
    }
    response = fetch_from_api(session, PORTAL_URL, {
        "resource_id": PORTAL_RESOURCE_ID,
        "filters": json.dumps({"datetime": list(slots)}, separators=(",", ":")),
        "limit": len(slots),
    })
    result = response.get("result") if isinstance(response, dict) and response.get("success") else None
    records = result.get("records") if isinstance(result, dict) else None
    if not isinstance(records, list):
        logging.warning("NESO Data Portal forecasts unavailable.")
        return {}
    forecasts = {}
    for record in records:
        if not isinstance(record, dict) or not isinstance(record.get("datetime"), str) or record["datetime"] not in slots:
            continue
        start = slots[record["datetime"]]
        for region_id in region_ids:
            value = record.get(PORTAL_REGIONS[region_id])
            if valid_intensity(value):
                forecasts[region_id, start] = value
    return forecasts


def fetch_history_forecasts(session, region_ids, now, days):
    """Request up to a week in daily batches, preserving the portal's 48-slot limit."""
    if not 1 <= days <= MAX_RECOVERY_DAYS:
        raise ValueError("History recovery must cover 1 to 7 days.")
    forecasts = {}
    for offset in range(days):
        end = now - timedelta(days=offset)
        forecasts.update(fetch_portal_forecasts(session, region_ids, end, RECOVERY_INTERVALS))
    return forecasts


def fetch_carbon_snapshot(session, region_ids, now, recover_history=False, recovery_days=1):
    """Resolve each region once, sharing both successes and failures across cities."""
    readings = fetch_bulk_carbon(session, region_ids, now)
    missing = region_ids - readings.keys()
    forecasts = {}
    if recover_history:
        forecasts = fetch_history_forecasts(session, region_ids, now, recovery_days)
    elif missing:
        forecasts = fetch_portal_forecasts(session, region_ids, now, 2)

    # Match the bulk interval when only some regions are missing.
    if readings:
        target = datetime.fromisoformat(next(iter(readings.values()))["carbon_datetime"])
    else:
        target = max((start for _, start in forecasts if now - start <= 2 * HALF_HOUR), default=None)
    for region_id in sorted(missing):
        value = forecasts.get((region_id, target))
        if value is not None:
            readings[region_id] = {
                "region_name": PORTAL_REGIONS[region_id],
                "carbon_datetime": target.strftime("%Y-%m-%dT%H:%MZ"),
                "carbon_intensity": value, "carbon_forecast": value, "carbon_value_type": "forecast",
                "carbon_source": "regional", "carbon_feed": "neso_portal",
            }
            continue
        response = fetch_regional_carbon_intensity(session, region_id)
        reading = current_carbon(response, now)
        if reading and response["data"][0].get("regionid") == region_id:
            readings[region_id] = {**reading, "carbon_source": "regional", "carbon_feed": "neso_region"}

    missing = region_ids - readings.keys()
    if missing:
        national = current_carbon(fetch_national_carbon_intensity(session), now)
        if national:
            logging.warning("Using national carbon data for regions %s.", sorted(missing))
            for region_id in missing:
                readings[region_id] = {
                    **national, "region_name": "National (Fallback)",
                    "carbon_source": "national_fallback", "carbon_feed": "neso_national",
                }
    return readings, forecasts


def extract_weather_data(weather_data, city):
    """Validate and normalize the subset of an OpenWeather response we use."""
    if not isinstance(weather_data, dict):
        return None
    try:
        coordinates = weather_data["coord"]
        return {
            "city": city,
            "temperature": weather_data["main"]["temp"],
            "weather_description": weather_data["weather"][0]["description"],
            "humidity": weather_data["main"]["humidity"],
            "wind_speed": weather_data.get("wind", {}).get("speed"),
            "weather_datetime": datetime.fromtimestamp(weather_data["dt"], timezone.utc).isoformat(),
            "latitude": coordinates["lat"],
            "longitude": coordinates["lon"],
            "weather_source": "OpenWeatherMap",
        }
    except (KeyError, IndexError, TypeError) as error:
        logging.error("Malformed weather response for %s: %s", city, error)
        return None


def validate_city_record(record):
    """Return data-quality errors for fields that Tableau depends on."""
    if not isinstance(record, dict):
        return ["record is not an object"]

    errors = []
    required_fields = (
        "city", "temperature", "weather_description", "humidity", "wind_speed", "weather_datetime",
        "latitude", "longitude", "region_id", "region_name", "carbon_intensity", "carbon_datetime",
        "air_quality_index", "data_collected_at", "collection_run_id",
        "weather_source", "air_quality_source", "carbon_source", "carbon_value_type",
    )
    if record.get("carbon_feed") != "neso_portal":
        required_fields += ("carbon_index",)
    for field in required_fields:
        if record.get(field) is None or record.get(field) == "":
            errors.append(f"missing {field}")

    bounds = {
        "temperature": (-90, 65), "humidity": (0, 100), "wind_speed": (0, 150),
        "latitude": (-90, 90), "longitude": (-180, 180), "carbon_intensity": (0, 2_000),
        "air_quality_index": (1, 5),
    }
    for field, (minimum, maximum) in bounds.items():
        value = record.get(field)
        if value is None:
            continue
        try:
            if not minimum <= float(value) <= maximum:
                errors.append(f"invalid {field}")
        except (TypeError, ValueError):
            errors.append(f"invalid {field}")

    for field in ("weather_datetime", "carbon_datetime", "data_collected_at"):
        value = record.get(field)
        if value:
            try:
                datetime.fromisoformat(value.replace("Z", "+00:00"))
            except (TypeError, ValueError):
                errors.append(f"invalid {field}")
    return errors


def process_city_data(session, city, region_id, api_key, collected_at, run_id, carbon_by_region=None, coordinates=None):
    """Fetch and combine data for a single city."""
    weather_info = extract_weather_data(fetch_current_weather(session, city, api_key, coordinates), city)
    if not weather_info:
        logging.warning("Weather data unavailable for %s; skipping city.", city)
        return None

    if coordinates is not None:
        weather_info["latitude"], weather_info["longitude"] = coordinates
    air_pollution_data = fetch_air_pollution(session, weather_info["latitude"], weather_info["longitude"], api_key)
    if isinstance(air_pollution_data, dict) and air_pollution_data.get("list"):
        air_sample = air_pollution_data["list"][0]
        components = air_sample.get("components", {})
        weather_info.update({
            "air_quality_index": air_sample.get("main", {}).get("aqi"),
            "air_co": components.get("co"),
            "air_no2": components.get("no2"),
            "air_o3": components.get("o3"),
            "air_so2": components.get("so2"),
            "air_quality_source": "OpenWeatherMap",
        })

    if carbon_by_region is None:
        carbon_by_region, _ = fetch_carbon_snapshot(session, {region_id}, datetime.fromisoformat(collected_at))
    carbon_info = carbon_by_region.get(region_id)
    if not carbon_info:
        logging.warning("Carbon data unavailable for %s; skipping city.", city)
        return None

    record = {
        **weather_info,
        **carbon_info,
        "region_id": region_id,
        "data_collected_at": collected_at,
        "collection_run_id": run_id,
        "schema_version": SCHEMA_VERSION,
        "data_quality_status": "valid",
    }
    validation_errors = validate_city_record(record)
    if validation_errors:
        logging.warning("Data-quality validation failed for %s: %s", city, "; ".join(validation_errors))
        return None
    return record


def normalise_dataset(dataframe):
    """Keep the Tableau data source schema stable across collection runs."""
    return dataframe.reindex(columns=OUTPUT_COLUMNS)


def read_normalised_dataset(filename):
    """Read an existing CSV, or return an empty data set with the expected schema."""
    try:
        return normalise_dataset(pd.read_csv(filename))
    except (FileNotFoundError, pd.errors.EmptyDataError):
        return pd.DataFrame(columns=OUTPUT_COLUMNS)


def prepare_history(dataframe):
    """Give imported legacy rows stable IDs before applying duplicate protection."""
    history = normalise_dataset(dataframe).copy()
    if history.empty:
        return history

    history["collection_run_id"] = history["collection_run_id"].astype("object")
    missing_run_id = history["collection_run_id"].isna() | history["collection_run_id"].eq("")
    history.loc[missing_run_id, "collection_run_id"] = [
        f"legacy-{index}" for index in history.index[missing_run_id]
    ]
    return history


def write_dataframe_atomically(dataframe, filename):
    """Write a CSV through a temporary file so readers never see a partial refresh."""
    path = Path(filename)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None
    try:
        with NamedTemporaryFile(mode="w", suffix=".tmp", prefix=f".{path.name}.", dir=path.parent, delete=False) as file:
            temporary_path = Path(file.name)
            dataframe.to_csv(file, index=False)
        os.replace(temporary_path, path)
    finally:
        if temporary_path and temporary_path.exists():
            temporary_path.unlink()


def write_json_atomically(payload, filename):
    """Write refresh status without exposing credentials or partial JSON."""
    path = Path(filename)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None
    try:
        with NamedTemporaryFile(mode="w", suffix=".tmp", prefix=f".{path.name}.", dir=path.parent, delete=False) as file:
            temporary_path = Path(file.name)
            json.dump(payload, file, indent=2)
            file.write("\n")
        os.replace(temporary_path, path)
    finally:
        if temporary_path and temporary_path.exists():
            temporary_path.unlink()


def write_outputs(snapshot, latest_filename, history_filename=None):
    """Replace the latest snapshot and optionally append deduplicated history."""
    latest_path = Path(latest_filename)
    latest_path.parent.mkdir(parents=True, exist_ok=True)
    previous_latest = read_normalised_dataset(latest_path)
    snapshot = normalise_dataset(snapshot)

    if history_filename:
        history_path = Path(history_filename)
        history_path.parent.mkdir(parents=True, exist_ok=True)
        history = read_normalised_dataset(history_path)
        if history.empty:
            history = prepare_history(previous_latest)
        history = pd.concat([prepare_history(history), snapshot], ignore_index=True)
        history = history.drop_duplicates(subset=["collection_run_id", "city"], keep="last")
        write_dataframe_atomically(history, history_path)

    write_dataframe_atomically(snapshot, latest_path)


def write_refresh_summary(summary_filename, run_id, latest_filename, metrics):
    """Publish a compact, credential-free status artifact for monitoring or Tableau."""
    if not summary_filename:
        return
    write_json_atomically({
        "schema_version": SCHEMA_VERSION,
        "run_id": run_id,
        "reported_at": datetime.now(timezone.utc).isoformat(),
        "latest_file": str(latest_filename),
        **metrics,
    }, summary_filename)


def normalise_database_records(dataframe):
    """Convert a snapshot to JSON-safe records for the PostgreSQL writer."""
    normalised = normalise_dataset(dataframe)
    normalised = normalised.astype("object").where(pd.notna(normalised), None)
    return normalised.to_dict(orient="records")


def insert_missing_forecasts(cursor, forecasts):
    """Fill gaps only, including when a retry overlaps a previous recovery window."""
    starts = [start for _, start in forecasts]
    cursor.execute("""
        SELECT (payload ->> 'region_id')::integer,
               date_bin(interval '30 minutes', (payload ->> 'carbon_datetime')::timestamptz,
                        timestamptz '2000-01-01 00:00:00+00')
        FROM carbon_dashboard.city_observations
        WHERE payload ->> 'carbon_source' = 'regional'
          AND payload ->> 'data_quality_status' = 'valid'
          AND payload ->> 'region_id' IN ('1', '2', '3', '4', '5', '6', '7', '8', '9',
                                         '10', '11', '12', '13', '14')
          AND NULLIF(payload ->> 'carbon_datetime', '') IS NOT NULL
          AND NULLIF(payload ->> 'carbon_intensity', '') IS NOT NULL
          AND data_collected_at >= %s
        UNION
        SELECT region_id, interval_start FROM carbon_dashboard.regional_forecasts
        WHERE interval_start BETWEEN %s AND %s
    """, (min(starts), min(starts), max(starts)))
    existing = set(cursor.fetchall())
    missing = [
        (region_id, start, value)
        for (region_id, start), value in forecasts.items()
        if (region_id, start) not in existing
    ]
    if not missing:
        return 0
    cursor.executemany("""
        INSERT INTO carbon_dashboard.regional_forecasts (region_id, interval_start, carbon_intensity)
        VALUES (%s, %s, %s) ON CONFLICT (region_id, interval_start) DO NOTHING
    """, missing)
    return cursor.rowcount


def write_database_snapshot(
    snapshot, database_url, connect=None, schema_filename=DEFAULT_DATABASE_SCHEMA_FILE,
    initialize_schema=False, forecasts=None,
):
    """Atomically publish a complete snapshot to PostgreSQL/Supabase.

    The writer appends every observation to history and replaces the current
    row for each city in one transaction. Schema migrations are opt-in so the
    runtime credential can have data-write permissions only. ``connect`` is
    injectable so this behaviour can be tested without a real database.
    """
    if not database_url:
        return

    if connect is None:
        try:
            import psycopg
        except ImportError as error:
            raise RuntimeError("PostgreSQL support requires: pip install -r requirements.txt") from error
        connect = psycopg.connect

    try:
        from psycopg.types.json import Json
    except ImportError:
        Json = lambda value: value

    schema_sql = None
    if initialize_schema:
        try:
            schema_sql = Path(schema_filename).read_text(encoding="utf-8")
        except OSError as error:
            raise RuntimeError(f"Unable to read database schema {schema_filename}: {error}") from error

    records = normalise_database_records(snapshot)
    if not records:
        raise RuntimeError("Refusing to replace the current database snapshot with no records.")

    insert_history = """
        INSERT INTO carbon_dashboard.city_observations
            (collection_run_id, city, data_collected_at, payload)
        VALUES (%(collection_run_id)s, %(city)s, %(data_collected_at)s, %(payload)s)
        ON CONFLICT (collection_run_id, city) DO UPDATE
        SET data_collected_at = EXCLUDED.data_collected_at,
            payload = EXCLUDED.payload
    """
    upsert_current = """
        INSERT INTO carbon_dashboard.current_city_conditions
            (city, collection_run_id, data_collected_at, payload)
        VALUES (%(city)s, %(collection_run_id)s, %(data_collected_at)s, %(payload)s)
        ON CONFLICT (city) DO UPDATE
        SET collection_run_id = EXCLUDED.collection_run_id,
            data_collected_at = EXCLUDED.data_collected_at,
            payload = EXCLUDED.payload
    """
    database_records = [{**record, "payload": Json(record)} for record in records]

    try:
        with connect(database_url) as connection:
            with connection.cursor() as cursor:
                if schema_sql:
                    cursor.execute(schema_sql)
                cursor.executemany(insert_history, database_records)
                cursor.executemany(upsert_current, database_records)
                return insert_missing_forecasts(cursor, forecasts) if forecasts else 0
    except Exception as error:
        raise RuntimeError(f"Database snapshot write failed: {type(error).__name__}") from error


def main(
    latest_filename=DEFAULT_LATEST_FILE,
    history_filename=DEFAULT_HISTORY_FILE,
    summary_filename=DEFAULT_SUMMARY_FILE,
    regions_filename=DEFAULT_REGIONS_FILE,
    database_url=None,
    initialize_database_schema=False,
    recover_history=False,
    recovery_days=1,
):
    """Collect a complete city snapshot and save it only when every city succeeds."""
    run_id = str(uuid4())
    started_at = datetime.now(timezone.utc)
    started = time.monotonic()
    expected_cities = 0
    all_data = []
    failed_cities = []
    database_published = False
    recovered_intervals = 0
    forecasts = {}
    database_url = database_url or os.environ.get("DATABASE_URL")

    def finish(status, failure_stage=None):
        write_refresh_summary(summary_filename, run_id, latest_filename, {
            "status": status,
            "failure_stage": failure_stage,
            "started_at": started_at.isoformat(),
            "duration_seconds": round(time.monotonic() - started, 2),
            "expected_cities": expected_cities,
            "collected_cities": len(all_data),
            "failed_cities": failed_cities,
            "national_fallback_cities": sum(row["carbon_source"] == "national_fallback" for row in all_data),
            "portal_fallback_cities": sum(row.get("carbon_feed") == "neso_portal" for row in all_data),
            "carbon_intervals_utc": sorted({row["carbon_datetime"] for row in all_data if row.get("carbon_datetime")}),
            "recovered_region_intervals": recovered_intervals,
            "recovery_days": recovery_days if recover_history else 0,
            "portal_region_intervals_available": len(forecasts),
            "database_published": database_published,
        })
        return status == "success"

    try:
        regions = load_regions(regions_filename, include_coordinates=True)
    except RuntimeError as error:
        logging.error("Refresh summary: regions configuration failed; output unchanged. %s", error)
        return finish("failed", "configuration")

    expected_cities = len(regions)
    if not 1 <= recovery_days <= MAX_RECOVERY_DAYS or (recovery_days > 1 and not recover_history):
        logging.error("A recovery window of 2 to 7 days requires --recover-history.")
        return finish("failed", "configuration")
    if recover_history and not database_url:
        logging.error("History recovery requires DATABASE_URL.")
        return finish("failed", "configuration")
    try:
        api_key = get_owm_api_key()
    except RuntimeError as error:
        logging.error("Refresh summary: 0/%d cities collected; output unchanged. %s", expected_cities, error)
        return finish("failed", "authentication")
    with CollectionSession() as session:
        try:
            _, first_city, first_coordinates = regions[0]
            validate_owm_api_key(session, api_key, first_city, first_coordinates)
        except RuntimeError as error:
            logging.error("Refresh summary: 0/%d cities collected; output unchanged. %s", expected_cities, error)
            return finish("failed", "authentication")

        collected_at = datetime.now(timezone.utc)
        region_ids = {region_id for region_id, _, _ in regions}
        carbon_by_region, forecasts = fetch_carbon_snapshot(
            session, region_ids, collected_at, recover_history, recovery_days
        )
        if region_ids - carbon_by_region.keys():
            failed_cities.extend(city for region_id, city, _ in regions if region_id not in carbon_by_region)
            logging.error("Missing recent carbon readings for %s. Keeping the last complete snapshot.", failed_cities)
            return finish("failed", "carbon")

        for region_id, city_name, coordinates in regions:
            try:
                city_data = process_city_data(
                    session, city_name, region_id, api_key, collected_at.isoformat(), run_id,
                    carbon_by_region, coordinates,
                )
                if city_data:
                    all_data.append(city_data)
                else:
                    failed_cities.append(city_name)
            except Exception:
                logging.exception("Unexpected error while collecting %s", city_name)
                failed_cities.append(city_name)

    if failed_cities:
        logging.error(
            "Refresh summary: %d/%d cities collected; output unchanged. Failed: %s",
            len(all_data), expected_cities, ", ".join(failed_cities),
        )
        return finish("failed", "collection")

    snapshot = normalise_dataset(pd.DataFrame(all_data))
    if database_url:
        try:
            recovered_intervals = write_database_snapshot(
                snapshot,
                database_url,
                initialize_schema=initialize_database_schema,
                forecasts=forecasts if recover_history else None,
            )
            database_published = True
        except RuntimeError as error:
            logging.error("Refresh summary: database write failed; local output unchanged. %s", error)
            return finish("failed", "database")
    try:
        write_outputs(snapshot, latest_filename, history_filename)
    except OSError as error:
        logging.error("Refresh summary: local output could not be saved. %s", type(error).__name__)
        return finish("failed", "local_output")
    logging.info(
        "Refresh summary: %d/%d cities collected; latest snapshot saved to %s%s.",
        len(snapshot),
        expected_cities,
        latest_filename,
        f"; history appended to {history_filename}" if history_filename else "",
    )
    return finish("success")


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--latest-file", default=DEFAULT_LATEST_FILE, help="CSV path for the current Tableau snapshot")
    parser.add_argument("--history-file", default=DEFAULT_HISTORY_FILE, help="CSV path for the appended history")
    parser.add_argument("--summary-file", default=DEFAULT_SUMMARY_FILE, help="JSON path for the latest refresh status")
    parser.add_argument("--regions-file", default=DEFAULT_REGIONS_FILE, help="CSV path for city and carbon-region mappings")
    parser.add_argument(
        "--database-url",
        help="PostgreSQL/Supabase URI; defaults to DATABASE_URL when set",
    )
    parser.add_argument(
        "--initialize-database-schema",
        action="store_true",
        help="Apply supabase/schema.sql before writing (one-time database-admin action)",
    )
    parser.add_argument("--no-history", action="store_true", help="Write only the current snapshot")
    parser.add_argument(
        "--recover-history", action="store_true",
        help="Fill missing regional carbon half-hours in PostgreSQL from archived NESO forecasts",
    )
    parser.add_argument(
        "--recovery-days", type=int, choices=range(1, MAX_RECOVERY_DAYS + 1), default=1,
        help="Number of days to check with --recover-history (default: 1)",
    )
    parser.add_argument("--no-summary", action="store_true", help="Do not write the refresh status JSON")
    return parser.parse_args()


if __name__ == "__main__":
    arguments = parse_args()
    raise SystemExit(main(
        arguments.latest_file,
        None if arguments.no_history else arguments.history_file,
        None if arguments.no_summary else arguments.summary_file,
        arguments.regions_file,
        arguments.database_url,
        arguments.initialize_database_schema,
        arguments.recover_history,
        arguments.recovery_days,
    ) is False)
