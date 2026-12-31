"""Offline tests: the API call is replaced, everything else (Parquet, dbt) is real."""

import copy
import json
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest

from quake import cli, ingest

FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "events.json").read_text())
NOW = datetime(2026, 12, 31, tzinfo=UTC)


class FakeApi:
    """Serves `events`, honouring the time range and result limit like the real API."""

    def __init__(self):
        self.events = {event["id"]: copy.deepcopy(event) for event in FIXTURE}
        self.calls = []

    def __call__(self, params):
        self.calls.append(params)
        start = datetime.fromisoformat(params["starttime"]).timestamp() * 1000
        end = datetime.fromisoformat(params["endtime"]).timestamp() * 1000
        hits = [e for e in self.events.values() if start <= e["properties"]["time"] <= end]
        return copy.deepcopy(hits[: params["limit"]])

    def revise(self, event_id, **properties):
        event = self.events[event_id]
        event["properties"] |= {"updated": event["properties"]["updated"] + 1000, **properties}


@pytest.fixture
def api(monkeypatch):
    fake = FakeApi()
    monkeypatch.setattr(ingest, "fetch", fake)
    return fake


def query(data_dir, sql):
    with duckdb.connect(str(data_dir / "quake.duckdb"), read_only=True) as con:
        return con.execute(sql).fetchall()


def test_backfill_twice_adds_nothing_the_second_time(api, tmp_path):
    assert ingest.backfill(tmp_path, now=NOW) == len(FIXTURE)
    assert ingest.backfill(tmp_path, now=NOW) == 0
    assert ingest.load_watermark(tmp_path) == NOW


def test_failed_backfill_leaves_no_watermark_and_can_be_rerun(api, monkeypatch, tmp_path):
    def fail_after_2000(params):
        if params["starttime"] >= "2000":
            raise OSError("network down")
        return api(params)

    monkeypatch.setattr(ingest, "fetch", fail_after_2000)
    with pytest.raises(OSError):
        ingest.backfill(tmp_path, now=NOW)
    with pytest.raises(SystemExit):
        ingest.incremental(tmp_path, now=NOW)

    monkeypatch.setattr(ingest, "fetch", api)
    ingest.backfill(tmp_path, now=NOW)
    stored = duckdb.read_parquet(str(tmp_path / "bronze" / "*.parquet")).fetchall()
    assert len(stored) == len(FIXTURE)


def test_layers_and_quarantine(api, tmp_path):
    ingest.backfill(tmp_path, now=NOW)
    cli.build(tmp_path)
    assert query(tmp_path, "select event_id, zone from silver_events order by 1") == [
        ("test_deep", "vrancea_intermediate"),
        ("test_outside", "elsewhere"),
        ("test_shallow", "vrancea_shallow"),
    ]
    assert query(tmp_path, "select event_id, reject_reason from silver_quarantine order by 1") == [
        ("test_blast", "not_earthquake"),
        ("test_no_mag", "no_magnitude"),
    ]
    assert (tmp_path / "gold" / "gold_recurrence.parquet").exists()


def test_revision_deletion_and_id_change(api, tmp_path):
    ingest.backfill(tmp_path, now=NOW)
    api.revise("test_deep", mag=7.0)
    api.revise("test_shallow", status="deleted")
    # The same earthquake comes back under a new preferred id.
    renamed = copy.deepcopy(api.events.pop("test_outside"))
    renamed["id"] = "test_renamed"
    renamed["properties"] |= {"updated": 5000, "ids": ",test_renamed,test_outside,"}
    api.events["test_renamed"] = renamed

    assert ingest.incremental(tmp_path, now=NOW) == 3
    assert api.calls[-1]["updatedafter"] == "2026-12-30T00:00:00+00:00"
    assert api.calls[-1]["includedeleted"] == "true"
    assert ingest.incremental(tmp_path, now=NOW) == 0
    cli.build(tmp_path)

    assert query(tmp_path, "select event_id, magnitude from silver_events order by 1") == [
        ("test_deep", 7.0),
        ("test_renamed", 4.0),
    ]
    reasons = dict(query(tmp_path, "select event_id, reject_reason from silver_quarantine"))
    assert reasons["test_shallow"] == "deleted"
    assert reasons["test_outside"] == "superseded"
    assert query(
        tmp_path,
        "select previous_magnitude, magnitude from gold_revisions where event_id = 'test_deep'",
    ) == [(6.9, 7.0)]


def test_response_at_the_cap_is_split(api, monkeypatch):
    monkeypatch.setattr(ingest, "PAGE_LIMIT", 2)
    features = ingest.fetch_range(datetime(1980, 1, 1, tzinfo=UTC), NOW)
    assert {f["id"] for f in features} == {event["id"] for event in FIXTURE}
    assert len(api.calls) > 1


def test_envelope_contract_rejects_unversionable_records():
    broken = copy.deepcopy(FIXTURE[0])
    del broken["properties"]["updated"]
    with pytest.raises(ValueError, match="contract"):
        ingest.check_envelope({"type": "FeatureCollection", "features": [broken]})
