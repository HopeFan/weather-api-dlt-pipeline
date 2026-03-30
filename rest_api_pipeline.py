from datetime import date, datetime, timedelta, timezone
from typing import Any, Generator

import dlt
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.auth import APIKeyAuth
from dlt.sources.rest_api import (
    RESTAPIConfig,
    rest_api_resources,
)

_OWM_BASE_URL = "https://api.openweathermap.org/data/3.0/"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _to_dt(unix: int | None) -> datetime | None:
    return datetime.fromtimestamp(unix, tz=timezone.utc) if unix else None


def _normalize_onecall(item: dict) -> dict:
    """Normalize types in the /onecall response before loading:
    - Convert Unix timestamps to UTC datetimes
    - Normalize pop/uvi to float (OWM sometimes returns 0 as int)
    - Convert moonrise/moonset of 0 to None (OWM uses 0 for "no event today")
    """
    if "current" in item:
        cur = item["current"]
        for f in ("dt", "sunrise", "sunset"):
            if f in cur:
                cur[f] = _to_dt(cur[f])

    for h in item.get("hourly", []):
        if "dt" in h:
            h["dt"] = _to_dt(h["dt"])
        h["pop"] = float(h.get("pop") or 0)
        h["uvi"] = float(h.get("uvi") or 0)

    for d in item.get("daily", []):
        if "dt" in d:
            d["dt"] = _to_dt(d["dt"])
        for f in ("sunrise", "sunset"):
            if f in d:
                d[f] = _to_dt(d[f])
        for f in ("moonrise", "moonset"):
            if f in d:
                d[f] = _to_dt(d[f]) if d[f] else None
        d["pop"] = float(d.get("pop") or 0)
        d["uvi"] = float(d.get("uvi") or 0)

    for m in item.get("minutely", []):
        if "dt" in m:
            m["dt"] = _to_dt(m["dt"])

    for a in item.get("alerts", []):
        for f in ("start", "end"):
            if f in a:
                a[f] = _to_dt(a[f])

    return item


def _normalize_timemachine_record(record: dict) -> dict:
    """Normalize types in a single /onecall/timemachine data record."""
    for f in ("dt", "sunrise", "sunset"):
        if f in record:
            record[f] = _to_dt(record[f])
    record["uvi"] = float(record.get("uvi") or 0)
    return record


# ---------------------------------------------------------------------------
# Custom resource: historical data (one API call per day)
# ---------------------------------------------------------------------------

@dlt.resource(
    name="onecall_timemachine",
    write_disposition="merge",
    primary_key="dt",
)
def onecall_timemachine(
    lat: float,
    lon: float,
    api_key: str,
    units: str = "metric",
    dt_cursor: dlt.sources.incremental[int] = dlt.sources.incremental(
        "dt",
        initial_value=None,
    ),
) -> Generator:
    """Fetch historical weather for each day from start_date up to yesterday.

    Uses dlt incremental on the `dt` field — subsequent runs only fetch new days.
    Initial backfill covers the last 30 days.
    """
    now = datetime.now(timezone.utc)

    # Determine the first day to fetch
    if dt_cursor.start_value is None:
        # First run — backfill 30 days
        start_day: date = (now - timedelta(days=30)).date()
    else:
        # Subsequent run — advance one day past the last loaded dt
        last_loaded = datetime.fromtimestamp(dt_cursor.start_value, tz=timezone.utc)
        start_day = last_loaded.date() + timedelta(days=1)

    end_day: date = (now - timedelta(days=1)).date()  # up to yesterday

    if start_day > end_day:
        return  # nothing new to load

    client = RESTClient(
        base_url=_OWM_BASE_URL,
        auth=APIKeyAuth(name="appid", api_key=api_key, location="query"),
    )

    current_day = start_day
    while current_day <= end_day:
        # Query at noon UTC to avoid DST edge cases
        dt_unix = int(
            datetime(current_day.year, current_day.month, current_day.day,
                     12, 0, 0, tzinfo=timezone.utc).timestamp()
        )
        response = client.get(
            "onecall/timemachine",
            params={"lat": lat, "lon": lon, "dt": dt_unix, "units": units},
        )
        payload = response.json()

        for record in payload.get("data", []):
            # Attach location context to each record
            record["lat"] = payload.get("lat")
            record["lon"] = payload.get("lon")
            record["timezone"] = payload.get("timezone")
            record["timezone_offset"] = payload.get("timezone_offset")
            yield _normalize_timemachine_record(record)

        current_day += timedelta(days=1)


# ---------------------------------------------------------------------------
# Source
# ---------------------------------------------------------------------------

@dlt.source(name="openweathermap")
def openweathermap_source(
    api_key: str = dlt.secrets.value,
    lat: float = dlt.config.value,
    lon: float = dlt.config.value,
    units: str = "metric",
) -> Any:
    """Load weather data from OpenWeatherMap One Call API 3.0.

    Resources:
        onecall_current   — current weather + 48h hourly + 8-day daily forecast (replace)
        onecall_timemachine — historical weather per day with incremental loading (merge)

    Args:
        api_key: OWM API key. Auto-loaded from secrets.toml under [sources.openweathermap].
        lat: Latitude. Auto-loaded from config.toml.
        lon: Longitude. Auto-loaded from config.toml.
        units: 'metric', 'imperial', or 'standard'. Default: 'metric'.

    Example:
        pipeline.run(openweathermap_source())                         # all resources
        pipeline.run(openweathermap_source().with_resources("onecall_timemachine"))
        pipeline.run(openweathermap_source(lat=-33.87, lon=151.21))  # Sydney
    """
    config: RESTAPIConfig = {
        "client": {
            "base_url": _OWM_BASE_URL,
            "auth": {
                "type": "api_key",
                "name": "appid",
                "api_key": api_key,
                "location": "query",
            },
        },
        "resource_defaults": {
            "write_disposition": "replace",
        },
        "resources": [
            {
                "name": "onecall_current",
                "endpoint": {
                    "path": "onecall",
                    "data_selector": "$",
                    "params": {"lat": lat, "lon": lon, "units": units},
                },
                "processing_steps": [{"map": _normalize_onecall}],
            },
        ],
    }
    yield from rest_api_resources(config)
    yield onecall_timemachine(lat=lat, lon=lon, api_key=api_key, units=units)


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------

def load_weather() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="openweathermap_weather",
        destination="duckdb",
        dataset_name="weather_data",
    )

    load_info = pipeline.run(openweathermap_source())
    print(load_info)  # noqa: T201


if __name__ == "__main__":
    load_weather()
