# OpenWeatherMap dlt Pipeline

A data pipeline that ingests weather data for any location using the
[OpenWeatherMap One Call API 3.0](https://openweathermap.org/api/one-call-3) and loads it into DuckDB using [dlt](https://dlthub.com).

Built as a companion to the **Pipeline To Insights** Substack series:
- [Part 1 — API Fundamentals](https://pipeline2insights.substack.com/p/api-fundamentals-for-data-engineers-part-1)
- [Part 2 — Pagination and Rate Limits](https://pipeline2insights.substack.com/p/api-fundamentals-part2-pagination-and-rate-limit)
- [Part 3 — Building a Real Pipeline with dlt](https://pipelinetoinsights.substack.com)

---

## What This Pipeline Does

| Resource | Endpoint | Write Mode | Description |
|---|---|---|---|
| `onecall_current` | `GET /onecall` | replace | Current conditions + 48h hourly + 8-day daily forecast |
| `onecall_timemachine` | `GET /onecall/timemachine` | merge + incremental | Historical weather, one record per day |

**First run:** loads current weather + 30-day historical backfill.
**Subsequent runs:** refreshes current weather + loads only new historical days.

### Tables created

```
onecall_current                  — 1 row (today's snapshot)
onecall_current__hourly          — 48 rows (hourly forecast)
onecall_current__daily           — 8 rows (daily forecast)
onecall_current__minutely        — 60 rows (next 60 min precipitation)
onecall_current__alerts          — active weather alerts
onecall_current__current__weather — current weather condition
onecall_timemachine              — 1 row per historical day
onecall_timemachine__weather     — weather condition per historical day
```

---

## Prerequisites

- Python 3.11+
- [`uv`](https://docs.astral.sh/uv/) (recommended) or `pip`
- An OpenWeatherMap account with the **One Call by Call** subscription

---

## Setup

### 1. Clone the repository

```bash
git clone <repo-url>
cd weather_api_dlt_pipeline
```

### 2. Install dependencies

With `uv` (recommended):

```bash
uv venv
uv pip install -r requirements.txt
```

Or with `pip`:

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 3. Get an OpenWeatherMap API key

1. Sign up at [openweathermap.org](https://openweathermap.org)
2. Go to your account → **API keys** and copy your key
3. Go to [openweathermap.org/api](https://openweathermap.org/api) → subscribe to **One Call API 3.0** (One Call by Call plan)
   - Free tier: 1,000 calls/day — a credit card is required but you won't be charged unless you exceed the limit
   - **Note:** new subscriptions can take up to 2 hours to activate

### 4. Add your API key

Open `.dlt/secrets.toml` and replace the placeholder:

```toml
[sources.openweathermap]
api_key = "your-api-key-here"
```

> `.dlt/secrets.toml` is listed in `.gitignore` — your key will never be committed.

### 5. Set your location

Open `.dlt/config.toml` and update the coordinates:

```toml
[sources.openweathermap]
lat = -37.8136   # your latitude
lon = 144.9631   # your longitude
```

Not sure of your coordinates? Search your city on [latlong.net](https://www.latlong.net).

---

## Run the Pipeline

```bash
uv run python rest_api_pipeline.py
```

On success you'll see:

```
Pipeline openweathermap_weather load step completed in X seconds
1 load package(s) were loaded to destination duckdb and into dataset weather_data
Load package ... is LOADED and contains no failed jobs
```

The data is stored in `openweathermap_weather.duckdb` in the project root.

---

## Explore the Data

Launch the dlt dashboard to browse tables and row counts:

```bash
uv run dlt pipeline openweathermap_weather show
```

Or inspect from Python:

```python
import dlt

pipeline = dlt.attach(pipeline_name="openweathermap_weather")
with pipeline.sql_client() as client:
    with client.execute_query("SELECT dt, temp, humidity FROM onecall_current__hourly LIMIT 10") as cur:
        print(cur.df())
```

---

## Change Location

To load weather for a different city, update `.dlt/config.toml`:

```toml
[sources.openweathermap]
lat = -33.8688   # Sydney
lon = 151.2093
```

Or pass coordinates directly in code:

```python
pipeline.run(openweathermap_source(lat=-33.8688, lon=151.2093))
```

---

## Project Structure

```
weather_api_dlt_pipeline/
├── rest_api_pipeline.py     # pipeline source code
├── requirements.txt         # dlt[duckdb] dependency
├── .dlt/
│   ├── config.toml          # location coordinates (safe to commit)
│   └── secrets.toml         # API key (never commit — in .gitignore)
└── openweathermap_weather.duckdb  # local DuckDB database (generated on run)
```

---

## How It Works

### Current weather (`onecall_current`)

Uses dlt's `RESTAPIConfig` to call the `/onecall` endpoint. The response is a single JSON object that dlt automatically normalises into parent/child tables (hourly, daily, minutely, alerts).

### Historical weather (`onecall_timemachine`)

A custom `@dlt.resource` that loops day by day from the last loaded date up to yesterday, making one API call per day. Uses `dlt.sources.incremental` on the `dt` field to track progress — subsequent runs only fetch days not yet loaded.

### Data normalisation

Both resources apply a normalisation step before loading:
- Unix timestamps → UTC `datetime` columns
- `pop` (probability of precipitation) and `uvi` → `float` (OWM inconsistently returns `0` as int)
- `moonrise`/`moonset` of `0` → `None` (OWM uses 0 to indicate "no event today")

---

## Built With

- [dlt](https://dlthub.com) — data load tool
- [DuckDB](https://duckdb.org) — local analytical database
- [OpenWeatherMap One Call API 3.0](https://openweathermap.org/api/one-call-3)
