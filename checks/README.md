# Data checks

Every check on the data, in one place. Checks run at three moments: **before** a batch is
written to bronze, **after** a silver or gold layer is published, and **once a month** on
how recent the data is. A batch that fails before writing goes to **quarantine**, with a
report of what was wrong.

```
 source ──► checks before writing ──► bronze ──► silver ──► layer checks ──► gold ──► layer checks
            (cbs.py, kvk.py)            │                   (layers.py)               (layers.py)
                 │ error                │
                 ▼                      └──── freshness, monthly (freshness.py): warnings only
            quarantine/ (quarantine.py): report.json + the data as received
```

## Errors and warnings

Every check returns a `CheckResult` ([`__init__.py`](__init__.py)): a name, passed or
not, a one-line detail, a few example values, and a **severity**:

- **error**: the batch is not written (bronze) or the next layer is not built (silver,
  gold). Something is wrong with the data itself.
- **warning**: reported, nothing is stopped. Something a person should look at, but not a
  reason to throw the data away (a doubtful value, a source that is late).

The checks never change the data. They flag it; fixing is a decision for a person or for
the next layer, where edge cases get a column of their own.

## The checks

| File | When | Checks | Severity | Run by |
|---|---|---|---|---|
| [`cbs.py`](cbs.py) | before writing a CBS batch to bronze | not empty; every dimension and measure column present (from the table's own metadata, `DataProperties`); every record is for the requested period; numeric measures are numbers or empty; no two records with the same dimension values; the table's structure is known | error | `pipeline/bronze/cbs.py`, on every request |
| [`cbs.py`](cbs.py) | every bronze CBS run | the table is not stopped by CBS; CBS updated it recently enough (`cbs.max_update_interval_days` in `config.yaml`: 122 days for quarterly, 456 for yearly tables) | warning | `pipeline/bronze/cbs.py`, Dagster, `tools/inspect_lakehouse.py` |
| [`kvk.py`](kvk.py) | before writing a KVK file to bronze | a readable zip with a CSV (or a CSV); not a file already loaded (SHA-256); `;`-separated with every required column; has rows, and not too many rows with a wrong number of fields | error | `pipeline/bronze/kvk.py` (also through Dagster and the agent) |
| [`kvk.py`](kvk.py) | same | values that look wrong (`actief` not J/N, legal form not BV/NV, a postcode region not 2 digits, an unknown date format); a doubtful file date | warning | same |
| [`layers.py`](layers.py) | after silver CBS is published | tables not empty; one run; unique keys; every key in a fact table exists in its dimension (period, sector, size) | error | Dagster, blocking: silver KVK and gold wait for it |
| [`layers.py`](layers.py) | same | fact rows whose characteristic is not in a CBS code list | warning | same |
| [`layers.py`](layers.py) | after silver KVK is published | not empty; one run; one KVK upload only (counting over several uploads would count each company twice); SBI sections A–U or `unknown` | error | Dagster, blocking |
| [`layers.py`](layers.py) | after gold is published | tables not empty (`gold_kvk_context` may be empty until a KVK file is loaded); one run; unique keys | error | Dagster; a failure shows in the Dagster UI |
| [`freshness.py`](freshness.py) | the 1st of the month, 09:00 | CBS: the newest period ended at most `cbs.max_data_age_months` ago (6 for quarters, 18 for years); KVK: the newest upload at most `kvk.max_snapshot_age_days` old (45) | warning | Dagster schedule |

The SBI crosswalk (an Excel file from CBS) is checked in
[`pipeline/bronze/reference.py`](../pipeline/bronze/reference.py) itself, because the
checks are about reading that one sheet; a file that fails is quarantined the same way.
[`files.py`](files.py) holds two helpers the checks and the ingestion share: a file's
SHA-256, and comparing header names without case or punctuation.

**Two freshness rules, on purpose.** The CBS lifecycle check (`cbs.py`) asks when CBS last
*changed* the table; the freshness check (`freshness.py`) asks how old the newest *period*
is. The second limit is longer, because CBS publishes a quarter weeks after it ends.
Both are warnings: a late source is a reason to look, not to stop.

## Quarantine

[`quarantine.py`](quarantine.py): a batch that fails a check with severity error is not
written, but kept for inspection:

```
lakehouse/quarantine/<source>/<UTC time>_<name>/
    report.json     what was checked, which checks failed (with examples), where the data came from
    records.json    the records as received (or a copy of the rejected file)
```

- The same content (by SHA-256) is quarantined only once, so a source that fails every
  run doesn't fill the folder with copies.
- A CBS batch is requested and checked again on the next run; a KVK or crosswalk file
  when it is loaded again.
- The monthly maintenance (`tools/maintenance.py`, the 15th) removes entries that are
  resolved (the data was loaded later) or older than `quarantine.retention_days` (90).
  A problem that still exists is quarantined again by the next run, so nothing goes
  unnoticed.
- `tools/inspect_lakehouse.py` lists what is in quarantine.

## Design decisions

- **Check before writing, not after.** A bad batch never reaches bronze, so nothing
  downstream has to undo it. Bronze keeps the data as received; the checks decide only
  whether it is received at all.
- **Blocking between layers.** In Dagster the layer checks are *blocking* asset checks: a
  failing error-level check stops the next layer from being built on top
  ([orchestration's README](../orchestration/README.md)). Gold has no next layer: a
  failing gold check shows in the Dagster UI, but the dashboard reads gold as it is.
- **Results, not exceptions.** A check returns its result with examples instead of
  stopping at the first problem, so one report shows everything that is wrong.
- **Independent of the pipeline.** `checks/` does not import from `pipeline/`. The
  checks take records or DataFrames, so the same code runs in ingestion, in Dagster and
  in pytest on small samples.
- **Limits in `config.yaml`**, with the reasoning next to them (for example why the
  freshness limit for quarters is 6 months, not 4).

## Proof of working

```bash
.venv/bin/pytest tests/test_checks.py
```

Expected: all pass (39 at the time of writing, under a second, no internet). They cover
every CBS check (passing, and failing with the right counts), quarantine (written once
per content, a file too), every KVK check (errors vs. warnings), and the lifecycle limits
on the real `config.yaml`, including the days just before CBS publishes. The layer checks
and freshness run in Dagster in `tests/test_orchestration.py` (a failing blocking check
stops gold; freshness warns without failing), and the quarantine cleanup in
`tests/test_maintenance.py`.
