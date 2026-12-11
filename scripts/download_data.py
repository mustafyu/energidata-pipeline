"""Download raw electricity prices and weather data for the pipeline.

Saves the API responses byte-for-byte, without parsing or changing them,
so that the bronze layer in Databricks receives the data exactly as the
source delivered it.

Sources (no API keys needed):
  * Prices:  hvakosterstrommen.no, one JSON file per day and price area.
             Free and open; please credit "Strømpriser levert av Hva koster strømmen.no".
  * Weather: Open-Meteo Historical Weather API (archive), CSV.
             CC BY 4.0, "Weather data by Open-Meteo.com". The free tier is non-commercial only.

Usage:
  python scripts/download_data.py                       # defaults: NO3 + Trondheim, Dec 2025 - Nov 2026
  python scripts/download_data.py --only prices
  python scripts/download_data.py --start 2026-01-01 --end 2026-01-31

Files that already exist are skipped, so the script is safe to re-run
after a network failure.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

PRICE_URL = "https://www.hvakosterstrommen.no/api/v1/prices/{year}/{month:02d}-{day:02d}_{area}.json"
WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"

# Hourly weather variables to request. Units are set explicitly in the request.
WEATHER_VARIABLES = ["temperature_2m", "precipitation", "wind_speed_10m", "cloud_cover"]

# A generic User-Agent so the API owners can see what kind of client this is.
USER_AGENT = "energidata-pipeline/0.1 (portfolio data engineering project)"

DEFAULT_START = date(2025, 12, 1)
DEFAULT_END = date(2026, 11, 30)
DEFAULT_AREA = "NO3"
# Trondheim city centre, the largest load centre in price area NO3.
DEFAULT_LOCATION = ("trondheim", 63.4305, 10.3951)

log = logging.getLogger("download")


def build_session() -> requests.Session:
    """Create an HTTP session that retries transient errors politely.

    Retries on 429 (rate limited) and 5xx, with exponential backoff
    (1s, 2s, 4s, ...). If the server sends a Retry-After header, it is honoured.
    """
    retry = Retry(
        total=5,
        backoff_factor=1,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
        raise_on_status=False,  # let raise_for_status() report the final error
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers["User-Agent"] = USER_AGENT
    return session


def fetch(session: requests.Session, url: str, params: dict | None = None) -> bytes:
    """GET a URL and return the raw response body, raising on HTTP errors."""
    response = session.get(url, params=params, timeout=30)
    if not response.ok:
        # Open-Meteo puts a readable reason in the error body; show it.
        raise requests.HTTPError(
            f"{response.status_code} for {response.url}: {response.text[:200]}",
            response=response,
        )
    return response.content


def write_atomic(path: Path, content: bytes) -> None:
    """Write to a temp file first, then rename, so a crash never leaves a half-written file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_bytes(content)
    tmp.replace(path)


def daterange(start: date, end: date):
    """Yield every date from start to end, inclusive."""
    for offset in range((end - start).days + 1):
        yield start + timedelta(days=offset)


def month_chunks(start: date, end: date):
    """Split [start, end] into (first_day, last_day) pairs, one per calendar month."""
    current = start
    while current <= end:
        next_month = (current.replace(day=1) + timedelta(days=32)).replace(day=1)
        yield current, min(next_month - timedelta(days=1), end)
        current = next_month


def download_prices(session, start: date, end: date, area: str, out_dir: Path, delay: float) -> list[str]:
    """Download one JSON file per day. Returns a list of days that failed."""
    target_dir = out_dir / "prices" / area
    failures: list[str] = []
    downloaded = skipped = 0

    for day in daterange(start, end):
        path = target_dir / f"{day.isoformat()}_{area}.json"
        if path.exists():
            skipped += 1
            continue

        url = PRICE_URL.format(year=day.year, month=day.month, day=day.day, area=area)
        try:
            body = fetch(session, url)
            # Sanity check only: make sure we got a non-empty JSON list,
            # not an HTML error page. The original bytes are what gets saved.
            parsed = json.loads(body)
            if not isinstance(parsed, list) or not parsed:
                raise ValueError("response is not a non-empty JSON list")
        except (requests.RequestException, ValueError) as exc:
            log.warning("prices %s failed: %s", day, exc)
            failures.append(day.isoformat())
            continue

        write_atomic(path, body)
        downloaded += 1
        time.sleep(delay)  # be polite: this is a free service run by a small company

    log.info("prices: %d downloaded, %d already present, %d failed", downloaded, skipped, len(failures))
    return failures


def download_weather(session, start: date, end: date, location: tuple[str, float, float],
                     out_dir: Path, delay: float) -> list[str]:
    """Download one CSV file per calendar month. Returns a list of months that failed."""
    name, lat, lon = location
    target_dir = out_dir / "weather" / name
    failures: list[str] = []
    downloaded = skipped = 0

    for first, last in month_chunks(start, end):
        path = target_dir / f"weather_{name}_{first:%Y-%m}.csv"
        if path.exists():
            skipped += 1
            continue

        params = {
            "latitude": lat,
            "longitude": lon,
            "start_date": first.isoformat(),
            "end_date": last.isoformat(),
            "hourly": ",".join(WEATHER_VARIABLES),
            # Request UTC. If you ask Open-Meteo for local time, it ignores
            # daylight saving changes, so we convert to Europe/Oslo ourselves in silver.
            "timezone": "GMT",
            "wind_speed_unit": "ms",
            "format": "csv",
        }
        try:
            body = fetch(session, WEATHER_URL, params=params)
            # Open-Meteo CSV always starts with a location metadata header.
            if not body.startswith(b"latitude,"):
                raise ValueError(f"unexpected CSV header: {body[:60]!r}")
        except (requests.RequestException, ValueError) as exc:
            log.warning("weather %s failed: %s", f"{first:%Y-%m}", exc)
            failures.append(f"{first:%Y-%m}")
            continue

        write_atomic(path, body)
        downloaded += 1
        time.sleep(delay)

    log.info("weather: %d downloaded, %d already present, %d failed", downloaded, skipped, len(failures))
    return failures


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", type=date.fromisoformat, default=DEFAULT_START, help="first day, YYYY-MM-DD")
    parser.add_argument("--end", type=date.fromisoformat, default=DEFAULT_END, help="last day (inclusive), YYYY-MM-DD")
    parser.add_argument("--area", default=DEFAULT_AREA, choices=["NO1", "NO2", "NO3", "NO4", "NO5"])
    parser.add_argument("--out", type=Path, default=Path("data/raw"), help="output folder (default: data/raw)")
    parser.add_argument("--only", choices=["prices", "weather"], help="download only one source")
    parser.add_argument("--delay", type=float, default=0.3, help="seconds to wait between requests")
    args = parser.parse_args(argv)
    if args.start > args.end:
        parser.error("--start must be on or before --end")
    return args


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)
    session = build_session()
    log.info("downloading %s to %s into %s", args.start, args.end, args.out.resolve())

    failures: list[str] = []
    if args.only in (None, "prices"):
        failures += download_prices(session, args.start, args.end, args.area, args.out, args.delay)
    if args.only in (None, "weather"):
        failures += download_weather(session, args.start, args.end, DEFAULT_LOCATION, args.out, args.delay)

    if failures:
        log.error("some downloads failed (re-run to retry): %s", ", ".join(failures))
        return 1
    log.info("done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
