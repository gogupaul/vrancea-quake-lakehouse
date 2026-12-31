"""Command line entry point: quake backfill | incremental | build | report."""

import argparse
import os
import subprocess
import sys
from pathlib import Path

import duckdb

from quake import ingest

ROOT = Path(__file__).resolve().parent.parent


def build(data_dir: Path) -> None:
    """Run dbt: silver and gold tables in DuckDB, mirrored to Parquet, plus tests."""
    for layer in ("silver", "gold"):
        (data_dir / layer).mkdir(parents=True, exist_ok=True)
    dbt = Path(sys.executable).with_name("dbt")
    project = str(ROOT / "dbt")
    subprocess.run(
        [
            str(dbt), "build",
            "--project-dir", project,
            "--profiles-dir", project,
            "--target-path", str(data_dir / "dbt_target"),
            "--log-path", str(data_dir / "logs"),
        ],
        env={**os.environ, "QUAKE_DATA_DIR": str(data_dir)},
        check=True,
    )  # fmt: skip


def report(data_dir: Path) -> None:
    with duckdb.connect(str(data_dir / "quake.duckdb"), read_only=True) as con:
        for table in (
            "gold_zone_summary",
            "gold_recurrence",
            "gold_depth_profile",
            "gold_major_events",
            "gold_decade_activity",
            "gold_revisions",
            "silver_quarantine_summary",
        ):
            print(f"\n== {table}")
            con.table(table).show(max_rows=60, max_width=160)


def main() -> None:
    parser = argparse.ArgumentParser(prog="quake", description=__doc__)
    parser.add_argument("command", choices=["backfill", "incremental", "build", "report"])
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data")
    args = parser.parse_args()
    data_dir = args.data_dir.resolve()
    data_dir.mkdir(parents=True, exist_ok=True)

    if args.command == "backfill":
        print(f"new event versions: {ingest.backfill(data_dir)}")
    elif args.command == "incremental":
        print(f"new event versions: {ingest.incremental(data_dir)}")
    elif args.command == "build":
        build(data_dir)
    else:
        report(data_dir)
