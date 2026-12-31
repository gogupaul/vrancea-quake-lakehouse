"""Bronze layer: pull events from the USGS FDSN API into append-only Parquet."""

import hashlib
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb

API_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
# Romania and its surroundings. The Vrancea zone itself is cut out later, in dbt.
BBOX = {"minlatitude": 43.5, "maxlatitude": 48.5, "minlongitude": 20.0, "maxlongitude": 30.0}
FIRST_YEAR = 1960
WINDOW_YEARS = 5
PAGE_LIMIT = 20000  # hard cap of the API
# Each incremental run looks back this far past the previous one, so that clock
# skew or a late-published revision is not lost. Duplicates are dropped anyway.
OVERLAP = timedelta(days=1)


def fetch(params: dict) -> list[dict]:
    """One API call. Returns the GeoJSON features, or fails loudly."""
    url = f"{API_URL}?{urllib.parse.urlencode(params)}"
    for attempt in range(4):
        try:
            with urllib.request.urlopen(url, timeout=60) as response:
                payload = json.load(response)
            break
        except (urllib.error.URLError, TimeoutError) as error:
            code = getattr(error, "code", None)
            if attempt == 3 or (code and code != 429 and code < 500):
                raise
            time.sleep(2**attempt)
    check_envelope(payload)
    return payload["features"]


def check_envelope(payload: dict) -> None:
    """Ingestion contract: without these fields a record cannot be versioned.

    A breach stops the run. Value rules (ranges, types) live in dbt, where bad
    rows are quarantined instead.
    """
    if payload.get("type") != "FeatureCollection" or not isinstance(payload.get("features"), list):
        raise ValueError("contract: response is not a GeoJSON FeatureCollection")
    for feature in payload["features"]:
        properties = feature.get("properties") or {}
        if not feature.get("id") or not isinstance(properties.get("updated"), int):
            raise ValueError(f"contract: feature without id or integer 'updated': {feature.get('id')}")


def fetch_range(start: datetime, end: datetime, **extra) -> list[dict]:
    """Fetch a time range, halving it whenever a response hits the API cap."""
    features = fetch(
        {
            "format": "geojson",
            "starttime": start.isoformat(),
            "endtime": end.isoformat(),
            "includedeleted": "true",
            "orderby": "time-asc",
            "limit": PAGE_LIMIT,
            **BBOX,
            **extra,
        }
    )
    if len(features) < PAGE_LIMIT:
        return features
    if end - start < timedelta(minutes=1):
        raise RuntimeError(f"more than {PAGE_LIMIT} events within one minute at {start}")
    middle = start + (end - start) / 2
    return fetch_range(start, middle, **extra) + fetch_range(middle, end, **extra)


def write_bronze(features: list[dict], data_dir: Path, ingested_at: datetime) -> int:
    """Append only the event versions not stored yet. Returns how many were new."""
    bronze = data_dir / "bronze"
    bronze.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    seen = set()
    if any(bronze.glob("*.parquet")):
        rows = con.read_parquet(str(bronze / "*.parquet")).select("event_id, payload_hash")
        seen = set(rows.fetchall())

    new_rows = []
    for feature in features:
        payload = json.dumps(feature, sort_keys=True, ensure_ascii=False)
        digest = hashlib.sha256(payload.encode()).hexdigest()
        if (feature["id"], digest) in seen:
            continue
        seen.add((feature["id"], digest))
        new_rows.append(
            (feature["id"], feature["properties"]["updated"], digest, ingested_at.isoformat(), payload)
        )
    if not new_rows:
        return 0

    con.execute(
        "create table batch (event_id varchar, updated_ms bigint, payload_hash varchar,"
        " ingested_at varchar, payload varchar)"
    )
    con.executemany("insert into batch values (?, ?, ?, ?, ?)", new_rows)
    name = f"batch-{ingested_at:%Y%m%dT%H%M%S%f}-{new_rows[0][2][:8]}.parquet"
    # Write then rename, so an interrupted run never leaves a half-written batch.
    partial = bronze / f"{name}.tmp"
    con.table("batch").write_parquet(str(partial))
    partial.rename(bronze / name)
    return len(new_rows)


def backfill(data_dir: Path, first_year: int = FIRST_YEAR, now: datetime | None = None) -> int:
    """Load full history window by window. Safe to interrupt and to run again."""
    now = now or datetime.now(UTC)
    added = 0
    for year in range(first_year, now.year + 1, WINDOW_YEARS):
        start = datetime(year, 1, 1, tzinfo=UTC)
        end = min(datetime(year + WINDOW_YEARS, 1, 1, tzinfo=UTC), now)
        features = fetch_range(start, end)
        new = write_bronze(features, data_dir, datetime.now(UTC))
        print(f"  {start:%Y}-{end:%Y}: {len(features)} fetched, {new} new")
        added += new
    save_watermark(data_dir, now)
    return added


def incremental(data_dir: Path, now: datetime | None = None) -> int:
    """Load only events created or revised since the last successful run."""
    now = now or datetime.now(UTC)
    since = load_watermark(data_dir) - OVERLAP
    features = fetch_range(datetime(FIRST_YEAR, 1, 1, tzinfo=UTC), now, updatedafter=since.isoformat())
    new = write_bronze(features, data_dir, datetime.now(UTC))
    save_watermark(data_dir, now)
    print(f"  updated after {since:%Y-%m-%d %H:%M} UTC: {len(features)} fetched, {new} new")
    return new


def load_watermark(data_dir: Path) -> datetime:
    state = data_dir / "state.json"
    if not state.exists():
        raise SystemExit("no watermark yet: run `quake backfill` first")
    return datetime.fromisoformat(json.loads(state.read_text())["watermark"])


def save_watermark(data_dir: Path, moment: datetime) -> None:
    (data_dir / "state.json").write_text(json.dumps({"watermark": moment.isoformat()}))
