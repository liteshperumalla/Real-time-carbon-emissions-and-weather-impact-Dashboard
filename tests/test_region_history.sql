BEGIN;

INSERT INTO carbon_dashboard.city_observations (collection_run_id, city, data_collected_at, payload)
SELECT lpad(run_id::text, 32, '0')::uuid, city, collected_at::timestamptz,
       jsonb_build_object('carbon_source', source, 'data_quality_status', 'valid',
                          'region_id', region, 'carbon_datetime', observed_at,
                          'carbon_intensity', intensity, 'carbon_value_type', value_type)
FROM (VALUES
    (1, 'Sheffield', '2026-01-01 10:05Z', 'regional', 5, '2026-01-01 10:00Z', 100, NULL),
    (2, 'Leeds',     '2026-01-01 10:10Z', 'regional', 5, '2026-01-01 10:00Z', 110, 'forecast'),
    (2, 'Sheffield', '2026-01-01 10:10Z', 'regional', 5, '2026-01-01 10:00Z', 110, 'forecast'),
    (3, 'Leeds',     '2026-01-01 10:15Z', 'regional', 5, '2026-01-01 10:00Z',  90, 'actual'),
    (4, 'Sheffield', '2026-01-01 10:20Z', 'regional', 5, '2026-01-01 10:00Z', 140, 'forecast'),
    (5, 'Sheffield', '2026-01-01 10:35Z', 'regional', 5, '2026-01-01 10:30Z', 130, 'forecast'),
    (6, 'Leeds',     '2026-01-01 11:05Z', 'regional', 15, '2026-01-01 11:00Z', 260, NULL),
    (7, 'London',    '2026-01-01 11:05Z', 'national_fallback', 13, '2026-01-01 11:00Z', 200, 'actual'),
    (8, 'Edinburgh', '2026-01-01 12:05Z', 'regional', 2, '2026-01-01 12:00Z',  75, NULL)
) AS fixture(run_id, city, collected_at, source, region, observed_at, intensity, value_type);

DO $$
DECLARE
    yorkshire carbon_dashboard.tableau_region_hourly%ROWTYPE;
    missing_hour carbon_dashboard.tableau_region_hourly%ROWTYPE;
    scotland carbon_dashboard.tableau_region_hourly%ROWTYPE;
BEGIN
    SELECT * INTO STRICT yorkshire FROM carbon_dashboard.tableau_region_hourly
    WHERE region_id = 5 AND hour_utc = timestamp '2026-01-01 10:00';
    ASSERT yorkshire.carbon_intensity_gco2_per_kwh = 110
       AND yorkshire.observed_intervals = 2 AND yorkshire.expected_intervals = 2
       AND yorkshire.actual_intervals = 1 AND yorkshire.forecast_intervals = 1;

    SELECT * INTO STRICT missing_hour FROM carbon_dashboard.tableau_region_hourly
    WHERE region_id = 13 AND hour_utc = timestamp '2026-01-01 11:00';
    ASSERT missing_hour.carbon_intensity_gco2_per_kwh IS NULL
       AND missing_hour.observed_intervals = 0;

    SELECT * INTO STRICT scotland FROM carbon_dashboard.tableau_region_hourly
    WHERE region_id = 2 AND hour_utc = timestamp '2026-01-01 12:00';
    ASSERT scotland.carbon_intensity_gco2_per_kwh = 75
       AND scotland.observed_intervals = 1 AND scotland.unclassified_intervals = 1;

    ASSERT (SELECT count(*) FROM carbon_dashboard.tableau_region_hourly) = 42;
    ASSERT (SELECT sum(observed_intervals) FROM carbon_dashboard.tableau_region_hourly) = 3;
END
$$;

-- A portal forecast fills an empty slot. A direct API reading takes priority.
INSERT INTO carbon_dashboard.regional_forecasts (region_id, interval_start, carbon_intensity)
VALUES (5, '2026-01-01 10:00Z', 250), (5, '2026-01-01 10:30Z', 300),
       (13, '2026-01-01 11:00Z', 66), (13, '2026-01-01 11:30Z', 84);

DO $$
BEGIN
    ASSERT (SELECT carbon_intensity_gco2_per_kwh = 110 AND portal_intervals = 0
            FROM carbon_dashboard.tableau_region_hourly
            WHERE region_id = 5 AND hour_utc = timestamp '2026-01-01 10:00');
    ASSERT (SELECT carbon_intensity_gco2_per_kwh = 75 AND portal_intervals = 2
                   AND forecast_intervals = 2 AND actual_intervals = 0 AND observed_intervals = 2
            FROM carbon_dashboard.tableau_region_hourly
            WHERE region_id = 13 AND hour_utc = timestamp '2026-01-01 11:00');
    ASSERT (SELECT count(*) FROM carbon_dashboard.current_city_conditions) = 0;
END
$$;

ROLLBACK;
