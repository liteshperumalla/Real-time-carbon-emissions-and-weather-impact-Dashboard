# UK Carbon & Weather Dashboard

Compare local weather and air quality with the electricity carbon intensity of the grid serving 17 cities across Great Britain. A Python collector joins two public APIs, validates each city, and publishes complete snapshots to Supabase for a live Tableau Cloud connection.

[Open the dashboard in Tableau Cloud](https://10ax.online.tableau.com/#/site/liteshperumallaattableau/views/RealtimeCarbonEmissionsDashboard/Realtime_Carbon_Emissions) · [View refresh runs](https://github.com/liteshperumalla/Real-time-carbon-emissions-and-weather-impact-Dashboard/actions/workflows/refresh-data.yml)

The interactive dashboard requires Tableau Cloud access.

## 60-second walkthrough

1. Find a city on the carbon intensity map. Values are expressed in **gCO₂/kWh**.
2. Compare city weather in the ranked charts, then use the scatterplot to explore its relationship with carbon intensity. Some cities share a regional carbon value.
3. Check the dashboard’s freshness banner before interpreting the snapshot. The collection date comes from the last published snapshot. The carbon timestamp is the start of the API’s half-hour interval.

[December 13, 2026 manual refresh](https://github.com/liteshperumalla/Real-time-carbon-emissions-and-weather-impact-Dashboard/actions/runs/49173276045) verified collection for **17 of 17 cities** and the refreshed date in Tableau. The [workflow](.github/workflows/refresh-data.yml) is configured to run every 30 minutes and supports manual dispatch.

## From API to dashboard

```mermaid
flowchart LR
    Actions["GitHub Actions"] --> Collector["Python collector"]
    Weather["OpenWeatherMap"] --> Collector
    Carbon["NESO Carbon Intensity API"] --> Collector
    Collector --> Check{"Every city valid?"}
    Check -->|Yes| DB["Supabase PostgreSQL<br/>Current snapshot + run history"]
    Check -->|Yes| CSV["Local CSV + status JSON"]
    Check -->|No| Keep["Record failure<br/>Retain the last good snapshot"]
    DB --> View["Typed read-only Tableau view"]
    View --> Dashboard["Tableau Cloud"]
```

Supabase stores one historical row per city and collection run and one current row per city. The collector writes both tables in one transaction. Temporary API failures get up to three attempts with exponential backoff. If a city fails validation or the database write fails, the previous current snapshot remains available. The local `refresh_summary.json` records status, city counts, failed cities, the schema version, and the run ID.

## How to read the carbon data

- **Metric.** NESO electricity carbon intensity is expressed in grams of CO₂ per kilowatt-hour. Weather and air quality are city-level. Carbon intensity is grid-region-level when regional data is available. [NESO Carbon Intensity API](https://carbon-intensity.github.io/api-definitions/)
- **Geography.** The [city mapping](regions.csv) records a representative outward postcode for each city and its NESO region ID. All 17 postcodes were checked against NESO’s lookup on December 13, 2026. The 17 cities cover 14 regions. Leeds and Sheffield share Yorkshire (5), Glasgow and Edinburgh share South Scotland (2), and Swansea and Cardiff share South Wales (7). [NESO postcode lookup](https://carbon-intensity.github.io/api-definitions/#get-regional-postcode-postcode)
- **Source and value.** `carbon_source` identifies a regional value or national fallback. Schema 2.1 adds `carbon_value_type` to identify an API-reported actual or forecast. When the API supplies both, the collector uses actual for `carbon_intensity` and retains `carbon_forecast` for the same interval. Treat fallback values as national and count shared regional observations once in regional analysis.
- **Historical comparability.** Pre-2.1 observations have no value-type label. Leeds, Glasgow, and Swansea previously used country-level aggregates, so use the corrected snapshots for historical comparisons involving those cities.

## Reproduce it

```bash
python3.11 -m venv venv
source venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
export OWM_API_KEY='your_openweathermap_key'
python updated.py
```

The default local output is `weather_data.csv` (latest snapshot), `weather_history.csv` (run history), and `refresh_summary.json` (attempt status). The tests run without API keys. The optional `--no-history` flag disables local CSV history. Custom region files require `city` and `region_id` columns. The optional postcode column documents how each assignment was verified.

For a hosted run, apply [`supabase/schema.sql`](supabase/schema.sql) with a database administrator account. Use an ingestion credential for the collector and a read-only Tableau account with access to `carbon_dashboard.tableau_current`. Set `DATABASE_URL` with `sslmode=require`, and add `DATABASE_URL` and `OWM_API_KEY` as repository secrets when using GitHub Actions. Apply the updated view to expose `carbon_value_type` to Tableau. A successful run with the schema 2.1 collector populates the field.

Data sources are [OpenWeatherMap](https://openweathermap.org/api) for weather and air pollution and [NESO’s Carbon Intensity API](https://carbonintensity.org.uk/) for electricity carbon intensity and generation mix.
