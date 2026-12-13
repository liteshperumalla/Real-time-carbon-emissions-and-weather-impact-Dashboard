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
    payload ->> 'carbon_value_type' AS carbon_value_type
FROM carbon_dashboard.current_city_conditions;

-- Tableau should use this view only. It prevents dashboard readers from
-- altering raw observations and guarantees one current record per city.
