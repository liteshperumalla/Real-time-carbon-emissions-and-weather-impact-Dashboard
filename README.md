# UK Weather and Carbon Tableau Data Pipeline

This project produces a Tableau-ready CSV by collecting current weather, air-quality, and UK carbon-intensity data for 17 cities.

## Setup

1. Create a virtual environment and install dependencies:

   ```bash
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```

2. Set your OpenWeatherMap API key. Do not put it in source code or commit it:

   ```bash
   export OWM_API_KEY="your_key"
   ```

3. Collect data:

   ```bash
   python updated.py
   ```

The collector validates the API once before collecting data, then writes only after all 17 cities pass data-quality checks. `weather_data.csv` is a clean current snapshot for Tableau; `weather_history.csv` preserves the prior snapshot and appends each successful refresh. Each run has a shared `collection_run_id`, and history is deduplicated by city and run. CSV and JSON outputs use temporary files before replacement, so Tableau never reads a partially written refresh.

## Supabase and Tableau Cloud

Google Drive is suitable only as a temporary demo source. For a hosted pipeline, create a free Supabase project and copy its PostgreSQL URI from **Connect**. Set it as `DATABASE_URL` (including `sslmode=require`) alongside `OWM_API_KEY`:

```bash
export DATABASE_URL='postgresql://...'
python updated.py
```

Apply `supabase/schema.sql` once through the Supabase SQL Editor, then run the collector with the restricted ingestion credential. It retains every run in `city_observations` and keeps one current row per city in `current_city_conditions`. Connect Tableau Cloud to PostgreSQL using a read-only database account and select `carbon_dashboard.tableau_current`. That view supplies a typed, stable Tableau schema and avoids exposing the raw write tables.

For automatic refreshes, push this repository to GitHub and add repository secrets named `OWM_API_KEY` and `DATABASE_URL`. The included workflow at `.github/workflows/refresh-data.yml` runs every 30 minutes and can also be started manually. The free tiers are appropriate for this lightweight dashboard but do not provide an uptime guarantee or automated database backups.

`regions.csv` contains the city-to-UK-carbon-region mapping. Update it to add or remove locations; the collector rejects missing or duplicate city/region values before making API calls.

Each attempt also writes `refresh_summary.json`, which reports whether the refresh succeeded, city counts, failures, run ID, schema version, and timestamp. It contains no credentials and can be surfaced in Tableau as a data-freshness indicator.

Temporary network failures (timeouts, rate limits, and common server errors) retry up to three times with exponential backoff. Authentication and invalid-request errors fail immediately. Each row identifies the weather, air-quality, and carbon source so Tableau can distinguish regional carbon measurements from national fallback data.

Use a different location or omit history when needed:

```bash
python updated.py --latest-file data/latest.csv --history-file data/history.csv
python updated.py --no-history
python updated.py --regions-file regions.csv --summary-file data/refresh_summary.json
python updated.py --no-summary
```

## Data sources

- [OpenWeatherMap](https://openweathermap.org/api): current weather and air pollution.
- [National Grid ESO Carbon Intensity API](https://carbonintensity.org.uk/): UK regional electricity carbon intensity and generation mix.

## Security

Keep API keys, service-account credentials, and recovery codes outside this repository. The `.gitignore` blocks common local secret files, but it cannot protect credentials that have already been shared or committed. Rotate any previously exposed credentials.

## Verification

Run the parser tests with:

```bash
python -m unittest discover -s tests -v
```
