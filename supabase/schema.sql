CREATE SCHEMA IF NOT EXISTS carbon_dashboard;

CREATE TABLE IF NOT EXISTS carbon_dashboard.city_observations (
    collection_run_id uuid NOT NULL,
    city text NOT NULL,
    data_collected_at timestamptz NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY (collection_run_id, city)
);

CREATE INDEX IF NOT EXISTS city_observations_city_collected_at_idx
    ON carbon_dashboard.city_observations (city, data_collected_at DESC);

CREATE TABLE IF NOT EXISTS carbon_dashboard.current_city_conditions (
    city text PRIMARY KEY,
    collection_run_id uuid NOT NULL,
    data_collected_at timestamptz NOT NULL,
    payload jsonb NOT NULL
);

-- Store recovered carbon forecasts separately from city weather observations.
CREATE TABLE IF NOT EXISTS carbon_dashboard.regional_forecasts (
    region_id integer NOT NULL CHECK (region_id BETWEEN 1 AND 14),
    interval_start timestamptz NOT NULL CHECK (
        interval_start = date_bin(interval '30 minutes', interval_start, timestamptz '2000-01-01 00:00:00+00')
    ),
    carbon_intensity double precision NOT NULL CHECK (carbon_intensity BETWEEN 0 AND 2000),
    recovered_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (region_id, interval_start),
    CHECK (interval_start + interval '30 minutes' <= recovered_at)
);

ALTER TABLE carbon_dashboard.regional_forecasts ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON carbon_dashboard.regional_forecasts FROM PUBLIC;

-- The hosted collector can fill missing intervals, but cannot edit earlier forecasts.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'carbon_ingestor') THEN
        GRANT SELECT, INSERT ON carbon_dashboard.regional_forecasts TO carbon_ingestor;
        DROP POLICY IF EXISTS read_forecasts ON carbon_dashboard.regional_forecasts;
        CREATE POLICY read_forecasts ON carbon_dashboard.regional_forecasts
            FOR SELECT TO carbon_ingestor USING (true);
        DROP POLICY IF EXISTS insert_forecasts ON carbon_dashboard.regional_forecasts;
        CREATE POLICY insert_forecasts ON carbon_dashboard.regional_forecasts
            FOR INSERT TO carbon_ingestor WITH CHECK (true);
    END IF;
END
$$;

CREATE OR REPLACE VIEW carbon_dashboard.tableau_current AS
SELECT
    city,
    NULLIF(payload ->> 'temperature', '')::double precision AS temperature,
    payload ->> 'weather_description' AS weather_description,
    NULLIF(payload ->> 'humidity', '')::double precision AS humidity,
    NULLIF(payload ->> 'wind_speed', '')::double precision AS wind_speed,
    NULLIF(payload ->> 'weather_datetime', '')::timestamptz AS weather_datetime,
    NULLIF(payload ->> 'latitude', '')::double precision AS latitude,
    NULLIF(payload ->> 'longitude', '')::double precision AS longitude,
    NULLIF(payload ->> 'region_id', '')::integer AS region_id,
    payload ->> 'region_name' AS region_name,
    NULLIF(payload ->> 'carbon_intensity', '')::double precision AS carbon_intensity,
    NULLIF(payload ->> 'carbon_forecast', '')::double precision AS carbon_forecast,
    NULLIF(payload ->> 'carbon_average', '')::double precision AS carbon_average,
    NULLIF(payload ->> 'carbon_datetime', '')::timestamptz AS carbon_datetime,
    payload ->> 'carbon_index' AS carbon_index,
    NULLIF(payload ->> 'air_quality_index', '')::integer AS air_quality_index,
    NULLIF(payload ->> 'air_co', '')::double precision AS air_co,
    NULLIF(payload ->> 'air_no2', '')::double precision AS air_no2,
    NULLIF(payload ->> 'air_o3', '')::double precision AS air_o3,
    NULLIF(payload ->> 'air_so2', '')::double precision AS air_so2,
    NULLIF(payload ->> 'gen_mix_biomass', '')::double precision AS gen_mix_biomass,
    NULLIF(payload ->> 'gen_mix_coal', '')::double precision AS gen_mix_coal,
    NULLIF(payload ->> 'gen_mix_imports', '')::double precision AS gen_mix_imports,
    NULLIF(payload ->> 'gen_mix_gas', '')::double precision AS gen_mix_gas,
    NULLIF(payload ->> 'gen_mix_nuclear', '')::double precision AS gen_mix_nuclear,
    NULLIF(payload ->> 'gen_mix_other', '')::double precision AS gen_mix_other,
    NULLIF(payload ->> 'gen_mix_hydro', '')::double precision AS gen_mix_hydro,
    NULLIF(payload ->> 'gen_mix_solar', '')::double precision AS gen_mix_solar,
    NULLIF(payload ->> 'gen_mix_wind', '')::double precision AS gen_mix_wind,
    data_collected_at,
    collection_run_id,
    payload ->> 'schema_version' AS schema_version,
    payload ->> 'data_quality_status' AS data_quality_status,
    payload ->> 'weather_source' AS weather_source,
    payload ->> 'air_quality_source' AS air_quality_source,
    payload ->> 'carbon_source' AS carbon_source,
    payload ->> 'carbon_value_type' AS carbon_value_type,
    payload ->> 'carbon_feed' AS carbon_feed
FROM carbon_dashboard.current_city_conditions;

CREATE OR REPLACE VIEW carbon_dashboard.tableau_region_hourly AS
WITH regions (region_id, region_name) AS (
    VALUES
        (1, 'North Scotland'), (2, 'South Scotland'), (3, 'North West England'),
        (4, 'North East England'), (5, 'Yorkshire'), (6, 'North Wales & Merseyside'),
        (7, 'South Wales'), (8, 'West Midlands'), (9, 'East Midlands'),
        (10, 'East England'), (11, 'South West England'), (12, 'South England'),
        (13, 'London'), (14, 'South East England')
),
regional_readings AS (
    SELECT
        (payload ->> 'region_id')::integer AS region_id,
        date_bin(interval '30 minutes', (payload ->> 'carbon_datetime')::timestamptz,
                 timestamptz '2000-01-01 00:00:00+00') AT TIME ZONE 'UTC' AS interval_utc,
        (payload ->> 'carbon_intensity')::double precision AS carbon_intensity,
        COALESCE(payload ->> 'carbon_value_type', 'unclassified') AS value_type,
        data_collected_at,
        collection_run_id,
        city,
        COALESCE(payload ->> 'carbon_feed' = 'neso_portal', false) AS from_portal
    FROM carbon_dashboard.city_observations
    WHERE payload ->> 'carbon_source' = 'regional'
      AND payload ->> 'data_quality_status' = 'valid'
      AND payload ->> 'region_id' IN ('1', '2', '3', '4', '5', '6', '7', '8', '9',
                                     '10', '11', '12', '13', '14')
      AND NULLIF(payload ->> 'carbon_datetime', '') IS NOT NULL
      AND NULLIF(payload ->> 'carbon_intensity', '') IS NOT NULL
    UNION ALL
    SELECT region_id, interval_start AT TIME ZONE 'UTC', carbon_intensity, 'forecast',
           recovered_at, NULL::uuid, NULL::text, true
    FROM carbon_dashboard.regional_forecasts
),
deduplicated AS (
    SELECT DISTINCT ON (region_id, interval_utc)
        region_id, interval_utc, carbon_intensity, value_type, from_portal
    FROM regional_readings
    ORDER BY region_id, interval_utc, (value_type = 'actual') DESC, from_portal,
             data_collected_at DESC, collection_run_id DESC, city
),
hourly AS (
    SELECT
        region_id,
        date_trunc('hour', interval_utc) AS hour_utc,
        avg(carbon_intensity) AS carbon_intensity_gco2_per_kwh,
        count(*)::integer AS observed_intervals,
        (count(*) FILTER (WHERE value_type = 'actual'))::integer AS actual_intervals,
        (count(*) FILTER (WHERE value_type = 'forecast'))::integer AS forecast_intervals,
        (count(*) FILTER (WHERE value_type NOT IN ('actual', 'forecast')))::integer AS unclassified_intervals,
        (count(*) FILTER (WHERE from_portal))::integer AS portal_intervals
    FROM deduplicated
    GROUP BY 1, 2
),
bounds AS (
    SELECT min(hour_utc) AS first_hour, max(hour_utc) AS last_hour
    FROM hourly
)
SELECT
    regions.region_id,
    regions.region_name,
    hours.hour_utc,
    hourly.carbon_intensity_gco2_per_kwh,
    COALESCE(hourly.observed_intervals, 0) AS observed_intervals,
    2 AS expected_intervals,
    COALESCE(hourly.actual_intervals, 0) AS actual_intervals,
    COALESCE(hourly.forecast_intervals, 0) AS forecast_intervals,
    COALESCE(hourly.unclassified_intervals, 0) AS unclassified_intervals,
    COALESCE(hourly.portal_intervals, 0) AS portal_intervals
FROM bounds
CROSS JOIN LATERAL generate_series(bounds.first_hour, bounds.last_hour, interval '1 hour') AS hours(hour_utc)
CROSS JOIN regions
LEFT JOIN hourly ON hourly.region_id = regions.region_id AND hourly.hour_utc = hours.hour_utc;

-- The named Tableau login gets SELECT on the views only. Apply grants separately
-- for the reader used by each environment.
REVOKE ALL ON carbon_dashboard.tableau_region_hourly FROM PUBLIC;
