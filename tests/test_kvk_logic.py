"""Bronze KVK: verification of an uploaded file (pipeline/bronze/kvk.py) and the agent's
tools around it (pipeline/bronze/kvk_agent.py). Offline: the batch log points at tmp_path."""
import json
import zipfile
from pathlib import Path

import pytest

from pipeline.bronze import kvk as k
from pipeline.bronze import kvk_agent as agent
from pipeline.common import paths

# Header and rows as in the real KVK file of 2026-10-01
REAL_HEADER = ('"Datum aanvang";"Actief";"Insolventie";"Rechtsvorm";"Postcode regio";'
               '"SBI activiteiten";"Hoofdactiviteiten";"Lidstaat"')
REAL_ROWS = [
    '"19720516";"J";"";"BV";"89";"64210,68203";"64210";"NL"',
    '"20060721";"J";"";"BV";"92";"47741,47742,47789,68203";"47741";"NL"',
    '"19540329";"N";"FAIL";"NV";"79";"6420";"6420";"NL"',
]


@pytest.fixture
def kvk_zip(tmp_path):
    path = tmp_path / "kvk.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("kvk.csv", "\r\n".join([REAL_HEADER, *REAL_ROWS]) + "\r\n")
    return path


def test_verify_recognises_every_column_of_the_real_header(kvk_zip):
    report = k.verify(str(kvk_zip))
    assert report["status"] == "PASSED", report["errors"]
    assert report["file"] == kvk_zip.name             # no folder: it holds a username (R10)
    assert report["row_count"] == 3
    assert report["warnings"] == []
    assert report["recognised_columns"] == {
        "start_date": "Datum aanvang", "active": "Actief", "legal_form": "Rechtsvorm",
        "postcode_region": "Postcode regio", "insolvency": "Insolventie",
        "sbi": "SBI activiteiten", "main_activity": "Hoofdactiviteiten",
        "member_state": "Lidstaat",
    }


def test_rejected_file_is_quarantined_with_its_report(tmp_path):
    bad = tmp_path / "kvk.csv"
    bad.write_text("just;one\n1;2\n", encoding="utf-8")                 # required columns missing
    report = k.verify(str(bad))
    assert report["status"] == "FAILED"
    folder = Path(report["quarantine"])
    assert folder.parent == paths.lakehouse().quarantine / "kvk"
    assert (folder / "kvk.csv").read_bytes() == bad.read_bytes()
    saved = json.loads((folder / "report.json").read_text(encoding="utf-8"))
    assert saved["status"] == "FAILED" and any("Required column missing" in e for e in saved["errors"])
    # verifying the same file again doesn't add a second copy
    assert k.verify(str(bad))["quarantine"] == "already in quarantine"


def test_passed_file_is_not_quarantined(kvk_zip):
    report = k.verify(str(kvk_zip))
    assert report["status"] == "PASSED" and "quarantine" not in report
    assert not paths.lakehouse().quarantine.exists()


# =========================================================================== inbox
def inbox_zip(name, rows=REAL_ROWS, age=0):
    import os
    k.inbox_dir().mkdir(parents=True, exist_ok=True)
    path = k.inbox_dir() / name
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("kvk.csv", "\r\n".join([REAL_HEADER, *rows]) + "\r\n")
    os.utime(path, (1_790_000_000 - age, 1_790_000_000 - age))
    return path


def test_empty_or_missing_inbox():
    listing = json.loads(agent.list_inbox())
    assert listing["files"] == [] and listing["new_files"] == []
    assert "get_dataset_info" in listing["next_step"]
    assert k.newest_new_inbox_file() is None


def test_list_inbox_tells_the_agent_which_file_is_new():
    inbox_zip("kvk.zip")
    listing = json.loads(agent.list_inbox())
    assert listing["new_files"] == ["kvk.zip"] and "verify_dataset" in listing["next_step"]


def test_inbox_lists_newest_first_and_marks_ingested_files(monkeypatch):
    old = inbox_zip("old.zip", age=86_400)
    inbox_zip("new.zip", rows=REAL_ROWS[:2])
    (k.inbox_dir() / "notes.txt").write_text("ignored", encoding="utf-8")
    monkeypatch.setattr(k, "ingested_hashes", lambda log_table=None: {k.sha256(old): "kvk_batch_1"})
    files = json.loads(agent.list_inbox())["files"]
    assert [f["file"] for f in files] == ["new.zip", "old.zip"]
    assert [f["already_ingested_as"] for f in files] == [None, "kvk_batch_1"]


def test_newest_new_file_skips_ingested_ones(monkeypatch):
    inbox_zip("old.zip", age=86_400)
    new = inbox_zip("new.zip", rows=REAL_ROWS[:2])
    assert k.newest_new_inbox_file() == "new.zip"
    monkeypatch.setattr(k, "ingested_hashes", lambda log_table=None: {k.sha256(new): "kvk_batch_2"})
    assert k.newest_new_inbox_file() == "old.zip"


def test_bare_file_name_is_looked_up_in_the_inbox(tmp_path, monkeypatch):
    path = inbox_zip("kvk.zip")
    monkeypatch.chdir(tmp_path)                    # not the inbox
    assert k.resolve_path("kvk.zip") == path.resolve()
    assert k.verify("kvk.zip")["status"] == "PASSED"
    elsewhere = Path(tmp_path.anchor) / "somewhere" / "else.zip"   # absolute, also on Windows
    assert k.resolve_path(f"'{elsewhere}'") == elsewhere



# =========================================================================== Dagster entry point
def test_dagster_ingest_needs_the_exact_file_name_as_confirmation(tmp_path_factory):
    inbox_zip("kvk.zip")
    wrong = k.ingest_confirmed_file("kvk.zip", "yes", confirmed_by="dagster:test")
    assert wrong["status"] == "CANCELLED" and not paths.lakehouse().kvk_data.exists()

    ok = k.ingest_confirmed_file("kvk.zip", "kvk.zip", confirmed_by="dagster:test")
    assert ok["status"] == "INGESTED" and ok["rows"] == 3
    from deltalake import DeltaTable
    log = DeltaTable(str(paths.lakehouse().kvk_log)).to_pandas()
    assert list(log["confirmed_by"]) == ["dagster:test"]
    again = k.ingest_confirmed_file("kvk.zip", "kvk.zip", confirmed_by="dagster:test")
    assert again["status"] == "FAILED"                # already ingested

    # lakehouse=...: another lakehouse has its own batch log, table and quarantine
    other = tmp_path_factory.mktemp("other")
    there = k.ingest_confirmed_file("kvk.zip", "kvk.zip", confirmed_by="t", lakehouse=other)
    assert there["status"] == "INGESTED"              # not in that lakehouse's log yet
    assert there["table"] == str(other / "bronze" / "kvk" / "basis_bedrijfsgegevens")
    assert len(DeltaTable(str(other / "bronze" / "kvk" / "_batch_log")).to_pandas()) == 1
    assert len(DeltaTable(there["table"]).to_pandas()) == 3            # the rows went there
    assert len(DeltaTable(str(paths.lakehouse().kvk_log)).to_pandas()) == 1     # the configured ones untouched
    assert len(DeltaTable(str(paths.lakehouse().kvk_data)).to_pandas()) == 3
    bad = other / "bad.csv"
    bad.write_text("just;one\n1;2\n", encoding="utf-8")
    folder = Path(k.verify(str(bad), lakehouse=other)["quarantine"])
    assert folder.parent == other / "quarantine" / "kvk" and not paths.lakehouse().quarantine.exists()


def test_rows_of_an_unlogged_batch_are_removed_before_the_next_load():
    """A crash between writing a batch's rows and logging it leaves rows that no batch
    log entry covers. The next load removes them first (pipeline/bronze/batchlog.py), so
    a retry never doubles them. Until 2026-11-27 only the crosswalk had a test of this."""
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake
    inbox_zip("first.zip")
    first = k.ingest_confirmed_file("first.zip", "first.zip", confirmed_by="t")
    data = paths.lakehouse().kvk_data
    # the crash: the same rows again under a batch_id that never reached the log
    rows = DeltaTable(str(data)).to_pyarrow_table()
    crashed = rows.set_column(rows.schema.get_field_index("_batch_id"), "_batch_id",
                              pa.array(["kvk_crashed"] * rows.num_rows, pa.string()))
    write_deltalake(str(data), crashed, mode="append")
    assert DeltaTable(str(data)).to_pandas()["_batch_id"].nunique() == 2

    inbox_zip("second.zip", rows=REAL_ROWS[:2])
    second = k.ingest_confirmed_file("second.zip", "second.zip", confirmed_by="t")
    assert second["status"] == "INGESTED"
    batches = DeltaTable(str(data)).to_pandas()["_batch_id"].value_counts().to_dict()
    assert batches == {first["batch_id"]: 3, second["batch_id"]: 2}     # the orphan rows gone


def test_dagster_entry_point_is_not_an_agent_tool():
    """The model must never be able to skip the human confirmation."""
    assert "ingest_confirmed_file" not in agent.TOOLS and "ingest" not in agent.TOOLS
    assert set(agent.TOOLS) == {"get_dataset_info", "list_inbox", "verify_dataset",
                            "ingest_verified_dataset", "list_batches"}


# =========================================================================== the agent's gates
# The model can call ingest_verified_dataset, but the code around it decides: only a file
# that passed verification, unchanged since, and only after the person types YES.
def agent_ingest(path, typed, monkeypatch):
    """ingest_verified_dataset as the model calls it; `typed` is what the person types."""
    monkeypatch.setattr("builtins.input", lambda prompt="": typed)
    return json.loads(agent.ingest_verified_dataset(str(path)))


def test_the_agent_cannot_ingest_a_file_that_was_not_verified(monkeypatch):
    path = inbox_zip("kvk.zip")
    result = agent_ingest(path, "YES", monkeypatch)
    assert result["status"] == "REFUSED" and not paths.lakehouse().kvk_data.exists()


def test_nothing_is_written_unless_the_person_types_yes(monkeypatch):
    path = inbox_zip("kvk.zip")
    assert json.loads(agent.verify_dataset(str(path)))["status"] == "PASSED"
    for typed in ("yes", "ja", "", "YES please"):
        assert agent_ingest(path, typed, monkeypatch)["status"] == "CANCELLED", typed
    assert not paths.lakehouse().kvk_data.exists()
    assert agent_ingest(path, "YES", monkeypatch)["status"] == "INGESTED"


def test_a_file_changed_after_verification_is_refused(monkeypatch):
    path = inbox_zip("kvk.zip")
    assert json.loads(agent.verify_dataset(str(path)))["status"] == "PASSED"
    inbox_zip("kvk.zip", rows=REAL_ROWS[:1])           # replaced after it was checked
    result = agent_ingest(path, "YES", monkeypatch)
    assert result["status"] == "REFUSED" and "changed" in result["reason"]
    assert not paths.lakehouse().kvk_data.exists()


# =========================================================================== KVK's own file date
def dated_zip(path, when=(2026, 10, 1, 23, 34, 22), rows=REAL_ROWS):
    """A KVK zip whose CSV carries the export time `when`, as in the real file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w") as z:
        z.writestr(zipfile.ZipInfo("kvk.csv", date_time=when),
                   "\r\n".join([REAL_HEADER, *rows]) + "\r\n")
    return path


def test_the_file_date_comes_from_the_zip(tmp_path):
    report = k.verify(str(dated_zip(tmp_path / "kvk.zip")))
    assert report["file_date"] == "2026-10-01"
    assert report["newest_start_date"] == "2006-07-21" and report["warnings"] == []


def test_no_file_date_in_a_loose_csv_or_an_undated_zip(tmp_path):
    csv = tmp_path / "kvk.csv"
    csv.write_text("\r\n".join([REAL_HEADER, *REAL_ROWS]) + "\r\n", encoding="utf-8", newline="")
    assert "file_date" not in k.verify(str(csv))
    undated = k.verify(str(dated_zip(tmp_path / "u.zip", (1980, 1, 1, 0, 0, 0))))
    assert "file_date" not in undated and "no file date in the zip" in undated["warnings"][0]


def test_a_start_date_after_the_file_date_makes_it_doubtful(tmp_path):
    rows = [*REAL_ROWS, '"20261015";"J";"";"BV";"30";"6420";"6420";"NL"']
    report = k.verify(str(dated_zip(tmp_path / "kvk.zip", rows=rows)))
    assert report["status"] == "PASSED"                    # a warning, not a rejection
    assert any("start dates after the file date" in w for w in report["warnings"])


def test_a_file_older_than_the_newest_snapshot_gets_a_warning():
    dated_zip(k.inbox_dir() / "nov.zip", when=(2026, 11, 12, 0, 0, 0))
    assert k.ingest_confirmed_file("nov.zip", "nov.zip", confirmed_by="t")["status"] == "INGESTED"
    report = k.verify(str(dated_zip(k.inbox_dir() / "oct.zip", rows=REAL_ROWS[:2])))
    assert report["status"] == "PASSED"                    # bronze keeps it as history
    assert any("older than the newest snapshot" in w for w in report["warnings"])


def test_the_batch_log_records_the_file_date():
    from deltalake import DeltaTable
    dated_zip(k.inbox_dir() / "kvk.zip")
    assert k.ingest_confirmed_file("kvk.zip", "kvk.zip", confirmed_by="t")["status"] == "INGESTED"
    log = DeltaTable(str(paths.lakehouse().kvk_log)).to_pandas()
    assert str(log["file_date"].iloc[0]) == "2026-10-01"
