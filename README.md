# UK Carbon & Weather Dashboard

Compare local weather and air quality with electricity carbon intensity across **30 cities and 14 grid regions** in Great Britain. A Python collector joins data from two public APIs, validates each city, and publishes complete snapshots to Supabase for a live Tableau Cloud dashboard.

**[Try the carbon planner](https://liteshperumalla.github.io/Real-time-carbon-emissions-and-weather-impact-Dashboard/)** · No Tableau login required. Choose a city, task duration, electricity use and finish time. The planner compares the first available start with the lowest forecast intensity before your deadline. Select **Update forecast** to fetch up to 24 hours of regional forecasts directly from NESO. The example and the seven-day history are saved snapshots. [Forecast API](https://carbon-intensity.github.io/api-definitions/#get-regional-intensity-from-fw48h)

In the saved Cardiff example, a two-hour, 2 kWh task would produce an estimated **650.5 g CO₂** at the first start or **221 g CO₂** in the lowest-carbon window. With a four-hour deadline, the estimated savings fall from **429.5 g to 36 g**. The calculation assumes constant power and uses the average intensity across consecutive half-hours.

![Tableau dashboard overview showing the freshness banner, regional carbon intensity map, ranked city temperatures, and the carbon intensity versus temperature scatterplot](docs/dashboard-preview.jpg)

*Dashboard snapshot from December 16, 2026, when the project covered 17 cities.*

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
    Portal["NESO Data Portal forecasts"] --> Collector
    Collector --> Check{"Every city valid?"}
    Check -->|Yes| DB["Supabase PostgreSQL<br/>Current snapshot + history + recovered forecasts"]
    Check -->|Yes| CSV["Local CSV + status JSON"]
    Check -->|No| Keep["Record failure<br/>Retain the last good snapshot"]
    DB --> View["Read-only current and hourly views"]
    View --> Dashboard["Tableau Cloud"]
```

Supabase stores one historical row per city and collection run and one current row per city. The collector writes both tables in one transaction. Temporary API failures get up to three attempts with exponential backoff. If a city fails validation or the database write fails, the previous current snapshot remains available.

## How to read the carbon data

- **Metric.** NESO electricity carbon intensity is expressed in grams of CO₂ per kilowatt-hour. Weather and air quality are city-level. Carbon intensity is grid-region-level when regional data is available. [NESO Carbon Intensity API](https://carbon-intensity.github.io/api-definitions/)
- **Geography.** The [city mapping](regions.csv) records each city’s sampling coordinates, a representative outward postcode and its NESO region ID. The 13 cities added on December 31, 2026 use postcode district coordinates from Postcodes.io. The original 17 retain their existing locations. York (YO1) maps to North East England (4), while Hull (HU1) maps to Yorkshire (5). [NESO postcode lookup](https://carbon-intensity.github.io/api-definitions/#get-regional-postcode-postcode) · [Postcodes.io](https://postcodes.io/docs/outcode/lookup/)
- **Comparisons.** Each city has local weather and air quality. Cities in the same grid region share a carbon reading. For a regional average, count each region once per half-hour. For city comparisons over time, use the same set of cities in each period.
- **Source and value.** `carbon_source` identifies a regional value or national fallback. Schema 2.1 added `carbon_value_type` to distinguish an actual from a forecast. When the API supplies both, the collector uses the actual for `carbon_intensity` and retains `carbon_forecast` for the same interval. Schema 2.2 adds `carbon_feed` to identify the endpoint. Earlier records have a null feed.
- **Collection order.** One [regional API request](https://carbon-intensity.github.io/api-definitions/#get-regional) serves all 30 cities (`neso_bulk`). For missing readings, the collector checks the [NESO Data Portal](https://www.neso.energy/data-portal/regional-carbon-intensity-forecast/regional_carbon_intensity_forecast) for a matching forecast (`neso_portal`), then the individual region (`neso_region`), then the national API (`neso_national`). The portal supplies intensity forecasts only, so its index and generation mix fields are empty. Both services depend on NESO and can share gaps.
- **Historical comparability.** Pre-2.1 observations have no value-type label. Leeds, Glasgow, and Swansea previously used country-level aggregates, so use the corrected snapshots for historical comparisons involving those cities.

## Historical trends

The read-only `carbon_dashboard.tableau_region_hourly` view provides one row per grid region and UTC hour. It takes one value per region and half-hour, prioritizing actuals, then direct API forecasts, then portal forecasts. National fallback and past country-level aggregates are excluded. Each hourly value is the average of the available half-hours. Coverage is visible as `observed_intervals` out of two and hours with zero observations have null intensity. The actual, forecast, and unclassified counts describe the values that contributed to each hour. `portal_intervals` counts the half-hours supplied by the portal within `forecast_intervals`.

Scheduled refreshes check the last 48 completed UTC half-hours for missing regional readings. For a longer gap, select **Run workflow** in GitHub Actions and choose up to seven days of history. The collector stores recovered forecasts in `carbon_dashboard.regional_forecasts`, keyed by region and half-hour. Weather and air quality reflect their original collection times.

On December 30, 2026, a seven-day recovery filled **3,192 missing region half-hours**. The hourly view then had **4,704 of 4,704** readings across 14 regions. All were forecasts. The planner shows daily means and source counts for the seven full UTC days from December 24 through 30. [Recovery run](https://github.com/liteshperumalla/Real-time-carbon-emissions-and-weather-impact-Dashboard/actions/runs/52800470572)

For the December 19–22, 2026 outage, the portal supplied 17 missing half-hours across all 14 regions. The 109 half-hours starting at 18:00 UTC on December 19 through 00:00 UTC on December 22 had no usable data from either feed.

The Tableau view lets you select one grid region at a time. Blank periods indicate missing observations. An hour with one of its two half-hour readings has partial coverage, shown in the tooltip. [Open the regional history worksheet](https://10ax.online.tableau.com/#/site/liteshperumallaattableau/views/RealtimeCarbonEmissionsDashboard/Regionalcarbonintensityovertime)

## Refresh checks

Each refresh makes 61 OpenWeatherMap calls before retries, including one access check and two requests per city. The collector spaces requests at least 1.1 seconds apart, including retries, to stay within the free plan’s 60 calls per minute. [OpenWeatherMap limits](https://openweathermap.org/price)

GitHub Actions runs Python and PostgreSQL tests on pull requests and pushes to `main`. Scheduled and manual refreshes run the same checks before writing to Supabase. Each collection attempt produces a credential-free JSON report with duration, city coverage, failure stage, fallback count, and database publication status. Actions displays the report and retains its JSON artifact for 14 days.

The pipeline targets minutes 13 and 43 UTC. GitHub can delay or drop scheduled runs, so check the dashboard’s freshness banner for the last successful snapshot. If every carbon source fails for a region, the workflow retries once after 90 seconds and retains both reports. A complete refresh requires valid weather, air quality and recent carbon data for every city. [GitHub scheduling behavior](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule) · [All refresh runs](https://github.com/liteshperumalla/Real-time-carbon-emissions-and-weather-impact-Dashboard/actions/workflows/refresh-data.yml)

## Reproduce it

```bash
python3.11 -m venv venv
source venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
export OWM_API_KEY='your_openweathermap_key'
python updated.py
```

The default local output is `weather_data.csv` (latest snapshot), `weather_history.csv` (run history), and `refresh_summary.json` (attempt status). The tests run without API keys. The optional `--no-history` flag disables local CSV history. Custom region files require `city` and `region_id` columns. Supply both `latitude` and `longitude` for every city to use fixed sampling points. Older configurations use city names. The optional postcode column documents the regional assignment.

Open [the planner](docs/index.html) locally in a browser to try the saved example. For a hosted refresh with a seven-day recovery, run `python updated.py --no-history --recover-history --recovery-days 7` with the database connection configured below.

For a hosted run, apply [`supabase/schema.sql`](supabase/schema.sql) with a database administrator account. Reapply it before enabling `--recover-history` on an existing database. The script grants the existing `carbon_ingestor` role SELECT and INSERT on the forecast table. Custom ingestion roles need equivalent grants and row-level security policies. Grant the read-only Tableau account schema usage and SELECT on `carbon_dashboard.tableau_current` and `carbon_dashboard.tableau_region_hourly`. Set `DATABASE_URL` with `sslmode=require`, and add `DATABASE_URL` and `OWM_API_KEY` as repository secrets when using GitHub Actions.

The [original Tableau workbook](<Real time Carbon Emissions and Weather Impact Dashboard.twbx>) is the earlier project version, before the Supabase connection and regional history worksheet.

Data sources are [OpenWeatherMap](https://openweathermap.org/api) for weather and air pollution and [NESO’s Carbon Intensity API](https://carbonintensity.org.uk/) for electricity carbon intensity and generation mix.

Supported by National Energy SO Open Data. [NESO Open Licence](https://www.neso.energy/data-portal/neso-open-licence)

Postcode coordinates from [Postcodes.io](https://postcodes.io/docs/licences/). Contains Ordnance Survey, National Statistics and NRS data © Crown copyright and database right 2025. Contains Royal Mail data © Royal Mail copyright and database right 2025.
