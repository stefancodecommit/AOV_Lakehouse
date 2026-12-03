"""Monthly maintenance (tools/maintenance.py): quarantine cleanup, KVK retention, personal
data in the KVK upload log, Delta optimize/vacuum."""
import json
from datetime import datetime, timedelta, timezone

import pandas as pd

from checks.quarantine import cleanup, list_entries, quarantine
from conftest import table_info
from pipeline.bronze import cbs as b
from pipeline.common import paths
from test_bronze_logic import periods
from test_delta import ABSENCE, DP_80072, records
from tools import maintenance as m

NOW = datetime(2026, 10, 5, 12, tzinfo=timezone.utc)


def entry_at(root, name, when, **report):
    """Quarantine an entry and backdate it to `when`."""
    folder = quarantine(root, report.pop("source", "cbs"), name, report, records=[{"n": name}])
    path = folder / "report.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    data["quarantined_at"] = when.isoformat()
    path.write_text(json.dumps(data), encoding="utf-8")
    return folder


def names(root):
    return sorted(e["name"] for e in list_entries(root))


# =========================================================================== cleanup()
def test_cleanup_removes_resolved_and_old_keeps_recent(tmp_path):
    entry_at(tmp_path, "recent", NOW - timedelta(days=10))
    entry_at(tmp_path, "old", NOW - timedelta(days=91))
    entry_at(tmp_path, "fixed", NOW - timedelta(days=1))
    def resolved(e):
        return "resolved: fixed" if e["name"] == "fixed" else None
    removed = cleanup(tmp_path, resolved, 90, now=NOW)
    assert sorted(r for _, r in removed) == ["older than 90 days (91 days)", "resolved: fixed"]
    assert names(tmp_path) == ["recent"]


def test_cleanup_dry_run_removes_nothing(tmp_path):
    entry_at(tmp_path, "old", NOW - timedelta(days=200))
    assert len(cleanup(tmp_path, lambda e: None, 90, now=NOW, dry_run=True)) == 1
    assert names(tmp_path) == ["old"]


def test_cleanup_keeps_unreadable_reports(tmp_path):
    folder = entry_at(tmp_path, "broken", NOW - timedelta(days=500))
    (folder / "report.json").write_text("{not json", encoding="utf-8")
    assert cleanup(tmp_path, lambda e: None, 90, now=NOW) == []
    assert folder.exists()


# =========================================================================== resolver
CBS_LOG = pd.DataFrame({
    "request_key": ["80072NED/TypedDataSet?Perioden=2026KW01#status=Definitief",
                    "80072NED/Perioden"],
    "table_id": ["80072NED", "80072NED"], "entity": ["TypedDataSet", "Perioden"],
    "period": ["2026KW01", None],
    "ingested_at": pd.to_datetime(["2026-10-03", "2026-10-03"], utc=True)})


def cbs_entry(period="2026KW01", entity="TypedDataSet", when="2026-10-01T00:00:00+00:00"):
    return {"source": "cbs", "table_id": "80072NED", "entity": entity, "period": period,
            "quarantined_at": when}


def test_cbs_entry_resolved_when_same_period_ingested_later():
    resolve = m.make_resolver({"cbs": CBS_LOG})
    assert resolve(cbs_entry()).startswith("resolved: 80072NED/TypedDataSet?Perioden=2026KW01")
    assert resolve(cbs_entry(entity="Perioden", period=None)) is not None


def test_cbs_entry_not_resolved_by_other_period_or_earlier_ingest():
    resolve = m.make_resolver({"cbs": CBS_LOG})
    assert resolve(cbs_entry(period="2026KW02")) is None
    assert resolve(cbs_entry(when="2026-10-04T00:00:00+00:00")) is None


def test_file_sources_resolved_by_a_later_batch():
    kvk = pd.DataFrame({"batch_id": ["kvk_1"], "status": ["success"],
                        "ingested_at": pd.to_datetime(["2026-10-03"], utc=True)})
    resolve = m.make_resolver({"kvk": kvk})
    assert resolve({"source": "kvk", "quarantined_at": "2026-10-01T00:00:00+00:00"}) == \
        "resolved: kvk_1 ingested later"
    assert resolve({"source": "kvk", "quarantined_at": "2026-10-04T00:00:00+00:00"}) is None
    assert resolve({"source": "reference", "quarantined_at": "2026-10-01T00:00:00+00:00"}) is None


# =========================================================================== end to end
def test_quarantined_period_is_cleaned_up_after_cbs_fixes_it(monkeypatch, tmp_path_factory):
    """Bad batch -> quarantine; CBS fixes it -> ingested; cleanup removes the entry."""
    state = {"value": "5,4"}
    monkeypatch.setattr(b, "ENDPOINTS", [ABSENCE])
    monkeypatch.setattr(b, "make_session", lambda: None)

    def fetch_all(session, url, params):
        if url.endswith("/Perioden"):
            return periods("2026KW01"), 1
        if url.endswith("/DataProperties"):
            return DP_80072, 1
        if url.endswith("/TableInfos"):
            return [table_info()], 1
        return records("2026KW01", state["value"]), 1

    monkeypatch.setattr(b, "fetch_all", fetch_all)
    b.run(None, False, False)
    assert len(list_entries(paths.lakehouse().quarantine)) == 1
    assert m.clean_quarantine() == []              # not resolved, not old: stays

    state["value"] = 5.4
    b.run(None, False, False)
    removed = m.clean_quarantine()
    assert len(removed) == 1 and removed[0][1].startswith("resolved: 80072NED/TypedDataSet")
    assert list_entries(paths.lakehouse().quarantine) == []

    # run(lakehouse=...): another lakehouse gets its own data, log and quarantine
    other = tmp_path_factory.mktemp("other")
    before = b.done_keys()
    state["value"] = "5,4"
    b.run(None, False, False, lakehouse=other)
    assert len(list_entries(other / "quarantine")) == 1 and list_entries(paths.lakehouse().quarantine) == []
    state["value"] = 5.4
    b.run(None, False, False, lakehouse=other)
    assert (other / "bronze" / ABSENCE.name / "_delta_log").exists()
    assert b.done_keys(other / "bronze" / "_ingestion_log") == before   # the same requests
    assert b.done_keys() == before                         # the configured log untouched



# =========================================================================== KVK retention
def kvk_batches(days, file_dates=None):
    """KVK bronze with one tiny batch per ingest day, all logged as success; `file_dates`
    (optional): KVK's export date per batch."""
    import pyarrow as pa
    from deltalake import write_deltalake
    for i, day in enumerate(days):
        ts = pd.Timestamp(day, tz="UTC")
        write_deltalake(str(paths.lakehouse().kvk_bronze / "basis_bedrijfsgegevens"), pa.table({
            "Actief": ["J", "N"], "_batch_id": [f"b{i}"] * 2,
            "_ingested_at": pa.array([ts] * 2, pa.timestamp("us", tz="UTC"))}), mode="append")
        write_deltalake(str(paths.lakehouse().kvk_bronze / "_batch_log"), pa.table({
            "batch_id": [f"b{i}"], "status": ["success"], "file_sha256": [f"sha{i}"],
            "ingested_at": pa.array([ts], pa.timestamp("us", tz="UTC")),
            "file_date": pa.array([file_dates[i] if file_dates else None], pa.date32())}),
            mode="append", schema_mode="merge")


def test_kvk_retention_keeps_newest_and_first_of_each_month():
    from deltalake import DeltaTable
    kvk_batches(["2026-08-03", "2026-08-20", "2026-09-01", "2026-09-15", "2026-10-02"])
    assert m.kvk_retention(dry_run=True) == ["b1", "b3"]
    assert len(DeltaTable(str(paths.lakehouse().kvk_bronze / "basis_bedrijfsgegevens")).to_pandas()) == 10

    assert m.kvk_retention() == ["b1", "b3"]
    rows = DeltaTable(str(paths.lakehouse().kvk_bronze / "basis_bedrijfsgegevens")).to_pandas()
    assert sorted(rows["_batch_id"].unique()) == ["b0", "b2", "b4"]
    log = DeltaTable(str(paths.lakehouse().kvk_bronze / "_batch_log")).to_pandas().set_index("batch_id")
    assert log.loc["b1", "status"] == "retired" and log.loc["b4", "status"] == "success"
    assert m.kvk_retention() == []                   # nothing left to do


def test_kvk_retention_keeps_the_newest_even_when_it_is_not_first_in_its_month():
    kvk_batches(["2026-10-01", "2026-10-20"])
    assert m.kvk_retention(dry_run=True) == []


def test_kvk_retention_goes_by_file_date_like_silver():
    from datetime import date
    # load order: Nov 12, Oct 1, Nov 19, Nov 5 (file dates). By file date the newest is
    # Nov 19 (b2), although Nov 5 (b3) was loaded last; the first of each month is Oct 1
    # (b1) and Nov 5 (b3). So only Nov 12 (b0) is retired.
    kvk_batches(["2026-11-13", "2026-11-20", "2026-11-21", "2026-11-22"],
                [date(2026, 11, 12), date(2026, 10, 1), date(2026, 11, 19), date(2026, 11, 5)])
    assert m.kvk_retention(dry_run=True) == ["b0"]


def test_kvk_retention_without_kvk_data():
    assert m.kvk_retention() == []


# =========================================================================== personal data (R10)
def upload_log(rows):
    """A KVK batch log with (batch_id, ingested_at, confirmed_by, report file) rows."""
    import pyarrow as pa
    from deltalake import write_deltalake
    write_deltalake(str(paths.lakehouse().kvk_bronze / "_batch_log"), pa.table({
        "batch_id": [r[0] for r in rows],
        "ingested_at": pa.array([pd.Timestamp(r[1], tz="UTC") for r in rows],
                                pa.timestamp("us", tz="UTC")),
        "confirmed_by": [r[2] for r in rows],
        "verification_report": [json.dumps({"file": r[3], "row_count": 3}) for r in rows],
        "status": ["success"] * len(rows)}))


def read_upload_log():
    from deltalake import DeltaTable
    return DeltaTable(str(paths.lakehouse().kvk_bronze / "_batch_log")).to_pandas().set_index("batch_id")


def test_personal_data_is_removed_from_old_rows_and_paths_from_all(monkeypatch):
    monkeypatch.setitem(m.settings, "retention", {"confirmed_by_days": 365,
                                                  "dagster_runs_days": 180})
    upload_log([("old", "2025-09-01", "stefan", "/home/stefan/inbox/kvk/a.zip"),
                ("new", "2026-09-01", "dagster:stefan", "/home/stefan/inbox/kvk/b.zip"),
                ("clean", "2026-10-01", "anna", "c.zip")])
    assert m.clear_personal_data(dry_run=True, now=NOW) == ["old", "new"]
    assert read_upload_log().loc["old", "confirmed_by"] == "stefan"      # dry run: unchanged

    assert m.clear_personal_data(now=NOW) == ["old", "new"]
    log = read_upload_log()
    assert log["confirmed_by"].to_dict() == {"old": "removed", "new": "dagster:stefan",
                                             "clean": "anna"}
    files = {b: json.loads(r)["file"] for b, r in log["verification_report"].items()}
    assert files == {"old": "a.zip", "new": "b.zip", "clean": "c.zip"}
    assert json.loads(log.loc["old", "verification_report"])["row_count"] == 3   # rest kept
    assert (log["status"] == "success").all() and len(log) == 3          # no row removed
    assert m.clear_personal_data(now=NOW) == []                           # nothing left


def test_personal_data_without_kvk_data():
    assert m.clear_personal_data() == []


# =========================================================================== Delta maintenance
def test_optimize_and_vacuum_removes_files_old_versions_no_longer_need(monkeypatch):
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake
    monkeypatch.setitem(m.settings, "delta", {"vacuum_retention_hours": 0})
    path = paths.lakehouse().root / "silver" / "t"
    for i in range(3):                               # three overwrites: two stale files
        write_deltalake(str(path), pa.table({"v": [i]}), mode="overwrite")
    assert m.optimize_and_vacuum(dry_run=True) == {"silver/t": 2}
    assert m.optimize_and_vacuum() == {"silver/t": 2}
    assert DeltaTable(str(path)).to_pandas()["v"].tolist() == [2]   # current data intact
    assert m.optimize_and_vacuum(dry_run=True) == {"silver/t": 0}


def test_delta_tables_skips_staging():
    import pyarrow as pa
    from deltalake import write_deltalake
    write_deltalake(str(paths.lakehouse().root / "silver" / "a"), pa.table({"v": [1]}))
    write_deltalake(str(paths.lakehouse().root / "silver" / "_staging" / "run" / "b"), pa.table({"v": [1]}))
    assert [p.name for p in m.delta_tables()] == ["a"]
