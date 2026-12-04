# Testing

How the project is tested, and how to check it yourself. This is the *testing* half of
phase 4 (model design and testing) and the proof of working for every phase.

```bash
.venv/bin/pytest            # all tests, ~85 s, no internet needed
```

Expected: all pass (425 at the time of writing, 1 deselected: the live test below). The
same suite runs on every push in GitHub Actions, on a clean Python 3.12.

## What is tested, per phase

| Phase | Test files | Tests* | What they prove |
|---|---|---|---|
| 1. Ingestion | `test_bronze_logic.py`, `test_checks.py`, `test_reference.py`, `test_kvk_logic.py` | 100 | only new data is requested; a failing batch is quarantined and retried; every CBS and KVK check; a file is never loaded twice |
| 2. Transformation | `test_silver_logic.py`, `test_kvk_silver.py` | 114 | every silver table and its keys; no padded keys; unknown keys flagged; SBI translation per case; silver KVK holds only the newest upload, and skips a rebuild when nothing it reads changed |
| 3. Serving | `test_gold.py`, `test_dashboard.py` | 53 | every gold table; every dashboard page, with and without *Final figures only* |
| 4. Model | `test_gold.py` (risk index), `test_backtest.py` | (in 53) + 5 | the risk index on data with known answers, and its backtest (each verdict judged on the year after it, and against a naive rule without the band) (see [gold's README](../pipeline/gold/README.md#phase-4--model-design-and-testing-the-risk-index)) |
| 6. Deployment & monitoring | `test_orchestration.py`, `test_maintenance.py`, `test_backup.py` | 41 | the Dagster graph, blocking checks, automation, the one-writer limit, maintenance (in order), log retention, backup and restore |
| All layers on real Delta tables | `test_delta.py` | 31 | bronze writes (revisions replace, repeats add nothing), silver end to end with types read back, publishing all-or-nothing, the run log |
| Documentation and tools | `test_lineage.py`, `test_readme_erd.py`, `test_doc_numbers.py`, `test_config.py`, `test_lakehouse_viewer.py`, `test_demo.py` | 77 | every silver and gold column has a documented origin; the generated docs are up to date; the data model diagrams in README.md name real tables, columns and keys; the documents state the real number of tests and lineage columns; config errors are caught; the viewer's statistics |

\* At the time of writing (2026-11-26).

## Kinds of tests

- **Unit tests** on pure logic: parsers, request keys, checks, the risk index arithmetic.
  Fast, on small hand-made data where the right answer is known in advance.
- **Integration tests on real Delta tables** in a temporary folder: write bronze, build
  silver and gold, read them back, publish, crash halfway, rerun.
- **Page tests:** every dashboard page runs headless with Streamlit's `AppTest`.
- **Orchestration tests:** Dagster materialises the assets in memory, with checks and
  automation.
- **One live test** against the real CBS API, off by default:
  `.venv/bin/pytest -m live` (needs internet).

## Safety nets

- **Tests never touch the real data.** [`conftest.py`](conftest.py) points the
  lakehouse, inbox and backup settings at a temporary folder; every module asks
  [`pipeline/common/paths.py`](../pipeline/common/paths.py) for its folders when it runs,
  so that moves all of them. It checks before *and* after every test that those folders,
  and any path a module holds, are outside the real data, and refuses every Delta write
  to the real `lakehouse/` or `inbox/` for the whole session.
- **The tests are tested.** Several were checked by breaking the code on purpose (e.g. the
  delete-before-write in bronze; also, before silver KVK was simplified to the newest
  upload, its `is_latest` flag and the redo of failed KVK runs): each time the right
  tests failed.
- **Documentation can't drift.** A new silver or gold column fails `test_lineage.py` until
  its origin is written down in `tools/lineage.py`, and the generated lineage documents
  must be up to date. `test_readme_erd.py` fails when the data model diagrams in
  README.md name a table, column or key that doesn't exist. `test_doc_numbers.py` fails when a document (the report, the Q&A,
  the requirements, this file) states a different number of tests than there are, and
  names the files to update.

## How a test run works

Every time it runs, pytest does three things:

1. **It builds the full list.** It looks in `tests/` (set in [`pytest.ini`](../pytest.ini)),
   opens every file named `test_*.py`, and lists every function in it whose name starts
   with `test_`. Each gets an ID, `file::function`, for example
   `tests/test_reference.py::test_first_load_writes_every_row_as_text`. Other functions
   in those files, such as `xlsx()` or `upload()`, are helpers the tests call; they are
   not on the list. A test marked `@pytest.mark.parametrize` runs once per set of inputs,
   so it is several entries (IDs ending in `[...]`); that is why there are more tests
   than `def test_` lines.
2. **It keeps the entries that match what you typed** (next section). With no arguments,
   `pytest.ini` adds `-m "not live"`, so only the live CBS test is left out.
3. **It runs what is left, one test at a time.** [`conftest.py`](conftest.py) is loaded
   automatically and prepares each test: a test asks for a *fixture* by naming it as a
   parameter (`tmp_path` gives it a fresh temporary folder), and fixtures marked
   `autouse` run for every test, such as the isolation described under "Safety nets".
   Afterwards every temporary change is undone, and pytest reports each failure and a
   summary.

What starts a run: you, with `.venv/bin/pytest`, or GitHub Actions on every push and pull
request ([`.github/workflows/tests.yml`](../.github/workflows/tests.yml): lint, then the
tests, on Ubuntu and on Windows). Nothing runs them automatically on a local commit.

## Run part of it

The command line only chooses which entries of the list run:

| You type | What runs |
|---|---|
| `.venv/bin/pytest` | every test, except those marked `live` |
| `.venv/bin/pytest tests/test_gold.py` | the tests in that file |
| `.venv/bin/pytest -k unlogged` | the tests whose name contains "unlogged", in any file |
| `.venv/bin/pytest "tests/test_gold.py::test_risk_index_history_is_the_quarterly_ratio"` | exactly that test |
| `.venv/bin/pytest -m live` | only the tests marked `live` (the real CBS API; needs internet) |
| `.venv/bin/pytest -x` | everything, but stop at the first failure |

To see which tests a command would run without running them, add `--collect-only`, for
example `.venv/bin/pytest -k unlogged --collect-only`: it prints their IDs and a count.
