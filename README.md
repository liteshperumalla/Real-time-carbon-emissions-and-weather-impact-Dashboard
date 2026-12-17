# UK Carbon & Weather Dashboard

Compare local weather and air quality with electricity carbon intensity across **17 cities and 14 grid regions** in Great Britain. A Python collector joins data from two public APIs, validates each city, and publishes complete snapshots to Supabase for a live Tableau Cloud dashboard.

![Tableau dashboard overview showing the freshness banner, regional carbon intensity map, ranked city temperatures, and the carbon intensity versus temperature scatterplot](docs/dashboard-preview.jpg)

*Dashboard snapshot from December 16, 2026.*

The interactive views require Tableau Cloud access. [Open the dashboard](https://10ax.online.tableau.com/#/site/liteshperumallaattableau/views/RealtimeCarbonEmissionsDashboard/Realtime_Carbon_Emissions) · [Explore regional history](https://10ax.online.tableau.com/#/site/liteshperumallaattableau/views/RealtimeCarbonEmissionsDashboard/Regionalcarbonintensityovertime)

## 60-second walkthrough

1. Find a city on the carbon intensity map. Values are expressed in **gCO₂/kWh**.
2. Compare city weather in the ranked charts, then use the scatterplot to explore its relationship with carbon intensity. Some cities share a regional carbon value.
3. Check the dashboard’s freshness banner, then open **Regional carbon intensity over time** and select a grid region. Hover over a point to see its UTC hour and half-hour coverage.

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
    DB --> View["Read-only current and hourly views"]
    View --> Dashboard["Tableau Cloud"]
```

Supabase stores one historical row per city and collection run and one current row per city. The collector writes both tables in one transaction. Temporary API failures get up to three attempts with exponential backoff. If a city fails validation or the database write fails, the previous current snapshot remains available.

## How to read the carbon data

- **Metric.** NESO electricity carbon intensity is expressed in grams of CO₂ per kilowatt-hour. Weather and air quality are city-level. Carbon intensity is grid-region-level when regional data is available. [NESO Carbon Intensity API](https://carbon-intensity.github.io/api-definitions/)
- **Geography.** The [city mapping](regions.csv) records a representative outward postcode for each city and its NESO region ID. All 17 postcodes were checked against NESO’s lookup on December 13, 2026. The 17 cities cover 14 regions. Leeds and Sheffield share Yorkshire (5), Glasgow and Edinburgh share South Scotland (2), and Swansea and Cardiff share South Wales (7). [NESO postcode lookup](https://carbon-intensity.github.io/api-definitions/#get-regional-postcode-postcode)
- **Source and value.** `carbon_source` identifies a regional value or national fallback. Schema 2.1 adds `carbon_value_type` to identify an API-reported actual or forecast. When the API supplies both, the collector uses actual for `carbon_intensity` and retains `carbon_forecast` for the same interval. Treat fallback values as national and count shared regional observations once in regional analysis.
- **Historical comparability.** Pre-2.1 observations have no value-type label. Leeds, Glasgow, and Swansea previously used country-level aggregates, so use the corrected snapshots for historical comparisons involving those cities.

## Historical trends

The read-only `carbon_dashboard.tableau_region_hourly` view provides one row per grid region and UTC hour. It keeps a single value per region and half-hour, prefers an API-reported actual when available, and otherwise uses the most recently collected value. National fallback and past country-level aggregates are excluded. Each hourly value is the average of the available half-hours. Coverage is visible as `observed_intervals` out of two and hours with zero observations have null intensity. The actual, forecast, and unclassified counts describe the values that contributed to each hour.

The Tableau view lets you select one grid region at a time. Blank periods indicate missing observations. An hour with one of its two half-hour readings has partial coverage, shown in the tooltip. [Open the regional history worksheet](https://10ax.online.tableau.com/#/site/liteshperumallaattableau/views/RealtimeCarbonEmissionsDashboard/Regionalcarbonintensityovertime)

## Refresh checks

GitHub Actions runs Python and PostgreSQL tests on pull requests and pushes to `main`. Scheduled and manual refreshes run the same checks before writing to Supabase. Each collection attempt produces a credential-free JSON report with duration, city coverage, failure stage, fallback count, and database publication status. Actions displays the report and retains its JSON artifact for 14 days.

The pipeline is scheduled every 30 minutes, at minutes 13 and 43 UTC. Run times can vary, so use the dashboard’s freshness banner to check the displayed snapshot. A verified December 16, 2026 scheduled run passed both test suites and published **17 of 17 cities** in **30.22 seconds** with zero national fallbacks. [Scheduled run and refresh report](https://github.com/liteshperumalla/Real-time-carbon-emissions-and-weather-impact-Dashboard/actions/runs/49942976809) · [All refresh runs](https://github.com/liteshperumalla/Real-time-carbon-emissions-and-weather-impact-Dashboard/actions/workflows/refresh-data.yml)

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

For a hosted run, apply [`supabase/schema.sql`](supabase/schema.sql) with a database administrator account. Use an ingestion credential for the collector. Grant the read-only Tableau account schema usage and SELECT on `carbon_dashboard.tableau_current` and `carbon_dashboard.tableau_region_hourly`. Set `DATABASE_URL` with `sslmode=require`, and add `DATABASE_URL` and `OWM_API_KEY` as repository secrets when using GitHub Actions.

The [original Tableau workbook](<Real time Carbon Emissions and Weather Impact Dashboard.twbx>) is the earlier project version, before the Supabase connection and regional history worksheet.

Data sources are [OpenWeatherMap](https://openweathermap.org/api) for weather and air pollution and [NESO’s Carbon Intensity API](https://carbonintensity.org.uk/) for electricity carbon intensity and generation mix.
