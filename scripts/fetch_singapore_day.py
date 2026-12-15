"""Download one day of raw Singapore real-time weather readings from data.gov.sg.

    python scripts/fetch_singapore_day.py 2026-12-13 out_dir

Writes every page of every variable as it came, one JSON file per page:
out_dir/<variable>/<date>/page-000.json. No API key is needed for this volume.
"""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

BASE = "https://api-open.data.gov.sg/v2/real-time/api"
VARIABLES = ("air-temperature", "relative-humidity", "wind-speed", "wind-direction", "rainfall")


def get(url: str, attempts: int = 6) -> bytes:
    for attempt in range(attempts):
        try:
            # The API refuses urllib's default client name.
            request = urllib.request.Request(url, headers={"User-Agent": "obs-ingest/0.1"})
            with urllib.request.urlopen(request, timeout=60) as resp:
                body: bytes = resp.read()
            return body
        except urllib.error.HTTPError as exc:
            if exc.code not in (429, 500, 502, 503, 504) or attempt == attempts - 1:
                print(exc.code, exc.read()[:500], file=sys.stderr)
                raise
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            if attempt == attempts - 1:
                raise
        time.sleep(2**attempt)
    raise AssertionError("unreachable")


def fetch_day(variable: str, date: str, out: Path) -> int:
    folder = out / variable / date
    folder.mkdir(parents=True, exist_ok=True)
    token = None
    pages = 0
    while True:
        query = {"date": date}
        if token:
            query["paginationToken"] = token
        body = get(f"{BASE}/{variable}?{urllib.parse.urlencode(query)}")
        (folder / f"page-{pages:03d}.json").write_bytes(body)
        pages += 1
        token = json.loads(body).get("data", {}).get("paginationToken")
        if not token or pages >= 500:
            return pages
        time.sleep(0.3)


def main() -> None:
    date, out = sys.argv[1], Path(sys.argv[2])
    for variable in VARIABLES:
        print(variable, fetch_day(variable, date, out), "pages")


if __name__ == "__main__":
    main()
