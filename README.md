# Vrancea earthquake lakehouse

![Vrancea Quake Lakehouse: 92% of magnitude 4+ Vrancea earthquakes are 60 km or deeper](docs/banner.png)

A small bronze / silver / gold pipeline over the [USGS FDSN event API](https://earthquake.usgs.gov/fdsnws/event/1/),
focused on Romania's Vrancea seismic zone.

**Question:** how often does Vrancea produce significant earthquakes, at what depth, and how does it
compare with the rest of Romania and its surroundings?

## Architecture

```mermaid
flowchart LR
    API[USGS FDSN event API] -->|"backfill (5-year windows)<br/>incremental (updatedafter)"| ING[ingest.py<br/>envelope contract]
    ING --> B[(bronze<br/>append-only Parquet<br/>one row per event version)]
    ING -.-> W[state.json<br/>watermark]
    B --> S1[silver_event_current<br/>latest version + reject reason]
    S1 --> S2[(silver_events<br/>dbt-enforced contract)]
    S1 --> Q[(silver_quarantine)]
    S2 --> G[(gold tables)]
    B --> R[gold_revisions]
```

Silver and gold are tables in DuckDB (`data/quake.duckdb`), also exported to Parquet.

## Run it

Needs [uv](https://docs.astral.sh/uv/). No API key.

```bash
uv sync --locked
uv run quake backfill      # full history since 1960
uv run quake build         # dbt models and data tests
uv run quake report        # print the gold tables
uv run quake incremental   # later: only new and revised events, then build again
uv run pytest              # offline, on a synthetic fixture
```

## How it handles the awkward parts

| Problem | Handling |
| --- | --- |
| Re-running a load | A version is stored once, keyed by event id and a hash of its JSON. |
| Interrupted backfill | Batches are written then renamed. The watermark is saved only after every window succeeds, so run it again. |
| Revised events | `updatedafter` with a one-day overlap. Silver keeps the latest version; `gold_revisions` shows what changed. |
| Deleted events | Requested with `includedeleted=true`, moved to quarantine. |
| Preferred id changes | A record that lists an older id among its aliases supersedes it. |
| API cap of 20,000 rows | A full response is split in half by time and requested again. |
| Data contracts | Missing id or `updated` stops the run. Bad values are quarantined with a reason. `silver_events` has an enforced dbt contract, and a test checks that every event lands in silver or quarantine. |

## Findings

From a backfill run on 31 December 2026. USGS revises its catalogue, so a later run can differ.

Scope: latitude 43.5 to 48.5, longitude 20 to 30, since 1960. "Vrancea" is the box 45.2 to 46.2 N,
26.0 to 27.5 E (a choice made here); inside it, 60 km and deeper counts as intermediate depth.

- 2,342 events fetched. 1,218 reached silver; 1,123 have **no magnitude** and 1 is not an earthquake.
  All events without a magnitude date from 2003 or earlier.
- Vrancea is mostly deep: of 330 events of magnitude 4 or more (M4+) in the box, 305 (92%) are
  60 km or deeper, and 274 are between 100 and 180 km.
- All four M6+ events in the whole study area are intermediate-depth Vrancea events:
  M7.5 (March 1977), M7.2 (August 1986), M7.0 and M6.3 (30 and 31 May 1990). None since.
- Since 1980:

| Zone | M4+ | M5+ | M6+ |
| --- | --- | --- | --- |
| Vrancea, intermediate depth | 275 | 24 | 3 |
| Vrancea, shallow | 23 | 1 | 0 |
| Elsewhere in the study area | 115 | 11 | 0 |

- That is one intermediate-depth M5+ about every 2 years on average. The M6+ average (15.7 years)
  rests on three events, two of them a day apart, and says little.

## Design choices

- **Plain Parquet and DuckDB, no table format or orchestrator.** The data is a few thousand rows.
  Delta or Iceberg would add moving parts without solving a problem this project has.
- **Bronze keeps raw JSON.** A new column or a fixed parsing rule needs a rebuild, not a re-download.
- **Silver and gold are rebuilt in full.** It takes about a second here and cannot drift from bronze.
  Incremental dbt models would pay off only at a much larger size.
- **The latest version wins even if it is invalid.** The event is quarantined; an older value that
  USGS has replaced is not served.
- **Events without a magnitude are quarantined**, not imputed.

## Limitations

- **The catalogue is incomplete for small events, and unevenly so.** Silver has 449 events below M4
  from the 2000s but 7 from the 2010s. That reflects what this catalogue recorded, not a change in
  seismicity, so compare M4+ counts only, and treat even those with care for the 1960s and 1970s.
- A national network (INFP) records far more Romanian events than this source.
- Magnitude types are mixed (`mb`, `ml`, `md`, `mw` and others) and are not converted.
- Recurrence figures are simple averages with aftershocks included. They are **not a forecast**.
- Incremental runs filter by area, so an event revised to a location outside the study box, or removed
  without a deletion marker, stays as last seen. A backfill does not remove it either; delete `data/`
  and reload.
- `gold_revisions` only shows changes between versions this pipeline stored. It is empty after a
  first load.
- Some place names arrive from the API with `?` in place of Romanian characters.
- No scheduler: run `quake incremental` by hand or from cron.

## Data source and licence

Earthquake data: U.S. Geological Survey, [ANSS Comprehensive Catalog](https://earthquake.usgs.gov/data/comcat/).
USGS states that USGS-authored or produced data and information are in the
[U.S. public domain](https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits)
and asks for credit. The catalogue also carries contributions from other agencies, which may have
their own terms; check them before redistributing data. This repository contains no downloaded data:
the test fixture is synthetic.

Code: [MIT](LICENSE).
