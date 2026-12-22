# TODO

Open work, in the order of `docs/PROJECT.md`. Each phase builds on the one before it.

Rule for every phase: run each new layer on real data and check it before building the
next layer on top of it.

## Where to continue (status 2026-12-18)

**Latest: the teacher's feedback (2026-12-18)**, details in section "Teacher feedback
(2026-12-18)" below. Marijn Janssen found the work very extensive and asked for more on
maintenance (who, costs), business benefits, how the tests ran and their results,
security, traceability (logging) and lock-in; the presentation is **5 minutes**, the
submission goes through **Canvas**, and he could not open the .pptx. Done that day, all
committed and pushed by the author (b4bfe2e, 71eedcf) or committed (308d0e5):

1. **Report** (b4bfe2e): 4.3 how the tests run and the result (425 passed, 18 December),
   4.5 the traceability chain, 5.2 benefits per user group, 5.3 maintenance (one owner in
   the data team; hours not known, so a **pilot** of a few monthly runs), costs, security
   and lock-in; the pilot also in the summary and recommendation 5. Cuts elsewhere to stay
   under 5,000 words.
2. **Presentation** (71eedcf): docs/presentatie.html, a 5-minute scrolling story in Dutch
   (five scenes, keyboard steps, N for speaker notes), and docs/presentatie.pdf, its
   print. The live demo is now for the questions afterwards. Opened in Firefox by the
   author; checked by Claude in Chromium only.
3. **A source for the Azure costs** (308d0e5): recalculated from Microsoft's Azure Retail
   Prices API (West Europe, 18 December 2026). The old ~EUR 50-200 missed the private
   endpoints; now **about EUR 100-250 a month** (pilot set-up ~EUR 95). Source in report
   5.3 and appendix A, in the presentation, and the full calculation in
   docs/cloud_design.md section 9. Report: **4,985 words**.

**Next time, open:**

- Push 308d0e5 (the cost source), if not done yet.
- ~~Decide: add the pilot's own figure (~EUR 95 a month, same source) to report 5.3 and
  the presentation?~~ Done 2026-12-20 in the **report only** (the author's request): 5.3
  says "In de opzet voor de pilot, met het dashboard alleen tijdens werktijd aan, is dat
  ongeveer EUR 95" after the EUR 100-250 range and its source. Report: **4,960 words**
  (LibreOffice count). The presentation keeps EUR 100-250; its speaker note already says
  about EUR 95.
- Rehearse the presentation with a timer (about one minute per scene).
- ~~The report's **submission date** on the title page, then export again and check the
  word count.~~ Done 2026-12-21: "Datum: 22 december 2026" (the author uploads on 22
  December); exported, 4,970 words (LibreOffice count); all 425 tests pass the same day.
- Submit through **Canvas**: the report (Word/PDF) and the presentation (the HTML file,
  with the PDF as a backup).
- Optional cleanup: Playwright's Chromium (~130 MB) in `~/.cache/ms-playwright`, used
  only to render the page; not part of the project.

### Status 2026-12-03 (kept as a log)

Built and run on real data: bronze (CBS, KVK, SBI crosswalk) with checks and quarantine
(CBS bronze with a column per field next to `raw_json`),
silver (CBS, KVK), gold (7 tables, with the risk index), the Streamlit dashboard, Dagster orchestration,
Docker Compose (including the KVK chat agent), column lineage, config, run log, the
lakehouse viewer with data quality statistics (`python -m tools.lakehouse_viewer`),
silver KVK (newest upload only, 2026-11-11), backup, log retention and vulnerability scanning
(2026-10-17), 380 tests (422 since 2026-11-27). Code is organised in `pipeline/` (per
layer) and `tools/` (2026-10-08), with a README per phase. Requirements in
docs/requirements.md (every Must met; open: FR-19 alerts, NFR-15 default password, left
open on purpose), Azure design in docs/cloud_design.md (not built). All committed; no containers or servers left running. See the README for how to start
everything (locally, or with `docker compose up -d`).

**The assignment** (Erasmus, Data and AI Engineering; slides "Day 1 - assignment", pages
10–18). Organisation: an **income-protection insurer** (AOV, sick leave and incapacity
for work). Proposal approved. Code on GitHub:
<https://github.com/stefancodecommit/AOV_Lakehouse>. **Deadline report + code: 4 January
2027**; presentation with demo in January. Grading: technical 40%, business value 25%,
data & AI engineering 20%, documentation 15%. See section "Assignment" below.

**Next steps, in order** (details and slide references in section "Assignment"):

Done: framing for the insurer, gold with the risk index (2026-10-15); requirements, README
per phase, Azure design, GDPR and risks, GenAI section, report and presentation
(2026-10-17); backup, log retention, vulnerability scanning incl. the Docker image,
Python 3.12 (2026-10-17 to 10-26); the review follow-up with the backtest, KVK's own file
date (2026-10-26); the author's reflection (2026-11-05); the demo launcher, the linter
(2026-11-09); the move to Ubuntu 26.04, locally and in CI (2026-11-11); a code review
with simplifications (2026-11-11 to 11-13, section "Code review"); a second review
(2026-11-20, same section): small KVK groups can no longer be worked out by subtraction,
and silver KVK takes the newest file date instead of the last file loaded; then all nine
of its nice-to-have items (407 tests). A third review (2026-11-26, optimizations: silver
KVK skips a rebuild when nothing changed, less memory and time in silver KVK and gold;
420 tests). A fourth review (2026-11-27, SOLID principles; section "Code review"): the
KVK agent split from the ingest, shared batch-log helpers, folders as parameters and one
place for the lakehouse layout (`pipeline/common/paths.py`), explicit inputs for the gold
builders, `_risk_row`, the HTTP part in `pipeline/bronze/odata.py`, an empty optional
table with its columns, and three tests (422 tests). The same day: a CBS update, the data
now runs to 2026 Q3, and the report, slides and demo follow it. Also that day: Q&A
question 13 ("why are facts and dimensions in silver?"), rewritten after checking the
Databricks and Microsoft docs (the star schema is usually gold; this silver matches
Databricks' own silver wording), with one sentence in README "The data model"; the
layers keep their names, and "regio" left the silver dimensions in report section 3.3.
Windows support (2026-12-03, section "Tests and CI"): instructions for PowerShell in
INSTRUCTIONS.md ("On Windows"), the demo launcher runs on Windows, and GitHub Actions
runs the tests on Windows too (424 tests).
A fifth review (2026-12-04, the big picture; section "Fifth review"): nothing structural;
the backtest got a baseline (a naive rule without the band is right in 98%; all its
misses are verdicts the index calls *around national*), with two sentences in the report
(4,975 words) and Q&A question 2 (425 tests).

Still open: nothing for the assignment except the author's part below. The code review
is finished (section "Code review", 2026-11-11 to 11-13; ERD added 2026-11-19). The second
review (2026-11-20) found nine nice-to-have items (three of them nits), listed in that
section under "Nice to have"; all nine are done (the same day). Because of that review,
before submitting: the Word report must be exported again
(`rapport.md` changed: test count and lineage columns). A fourth review (2026-11-27,
SOLID principles) logged optional design items in section "Code review"; none is needed
for the assignment. Status 2026-11-27: every item of the fourth review is done, and the
report was exported again after the Q3 update (4,945 words) and after removing
"regio" from section 3.3 (4,944 words); what is left is the
author's part below and the checks under "Before submitting" (section "Code review"),
which stay open until the report is handed in.

Optional work removed from this list on 2026-11-19 (the author's decision: not needed
for the assignment): a backup on another disk, pandas 3, checking for a new SBI
crosswalk version, Polars for silver KVK, email/Slack alerts, re-running the palette
validator, reporting the deltalake exit race upstream, `ruff format` and mypy, and the
privacy notice on `confirmed_by`. The report's chapter 5 keeps the ones worth naming as
next steps.

**Last: the author's part** (only the author can do this):
1. ~~**GenAI reflection**~~ in report section 5.4 (done 2026-11-05, 237 words; the whole
   Word document is now 4,944 words). Not in docs/genai_use.md (the author's choice);
   its placeholder section 6 was removed
2. **Title page** of the report: name and student number filled in (2026-11-11; the whole
   Word document is now 4,942 words; 4,945 since the Q3 update of 2026-11-27; 4,944 since "regio" left section 3.3 the same day). Still open: the **date** of submission; then
   export again (`python -m tools.export_report`) and tick the Report item in section
   "Assignment"
3. **Presentation:** practise the Q&A (docs/qa_practice.md), rehearse the demo
   (docs/demo.md; start everything with `python -m tools.demo`), make the fallback
   screenshots the day before

Run order (from the project folder, with the virtualenv):

    .venv/bin/python -m pipeline.bronze.cbs                # CBS API -> bronze (only new data)
    .venv/bin/python -m pipeline.bronze.reference          # SBI crosswalk (skips a known file)
    .venv/bin/python -m pipeline.bronze.kvk --inbox        # newest new KVK file in inbox/kvk/
    .venv/bin/python -m pipeline.silver.cbs
    .venv/bin/python -m pipeline.silver.kvk  # needs silver CBS (crosswalk)
    .venv/bin/python -m pipeline.gold.build
    .venv/bin/python -m tools.inspect_lakehouse  # overview, warnings, problems
    .venv/bin/streamlit run dashboard/app.py     # the dashboard
    DAGSTER_HOME=$PWD/orchestration .venv/bin/dagster dev -f orchestration/definitions.py
                                                   # Dagster UI: http://localhost:3000
    .venv/bin/pytest                               # tests (live CBS test: -m live)

Local setup: `.venv/` holds the Python packages (`pip install -r requirements-dev.txt`).
Ollama is installed in `~/.local/ollama` (no sudo) with model `qwen2.5:7b`; start the
server with `~/.local/ollama/bin/ollama serve` before using the KVK agent in chat mode
(not needed for `--inbox` / `--file`).

## Code review (2026-11-11 to 2026-11-13)

A critical review of the whole codebase, done with Claude (GenAI) at the author's
request: *"be critical and check if everything is needed"*. The author decided on every
point; each change was checked with the tests and, where data was involved, on a copy of
the real lakehouse (gold before and after compared) before the real lakehouse was touched.

Findings that were fixed:
- [x] **Bug:** `tools/inspect_lakehouse.py` checked only 5 of the 7 gold tables (not the
      risk index tables). Cause: the list of tables was kept in five places. Now one
      list in `checks/layers.py` (commit d68598a, 2026-11-11)
- [x] Migration code removed that the real lakehouse no longer needed:
      `--rebuild-columns`, silver's `raw_json` fallback, `--backfill-file-dates`, shims
      for older deltalake/pyarrow versions; unused `Endpoint` options (d68598a)
- [x] **Silver KVK simplified to the newest upload** (commit 4554632, 2026-11-11):
      nothing used the snapshot history in silver (see section 2, "KVK: silver holds
      only the newest upload"); bronze keeps the uploads. About 360 lines fewer
      (code, tests and docs together)
- [x] **CBS 81644NED removed** (establishments per region; no gold table used it)
      (commit c08684d, 2026-11-13)
- [x] **CBS 83130NED removed** (the old absence survey; no gold table used it, and with
      start year 2020 it added no years) (commit 7d68a7b, 2026-11-13)
- Result: 3 CBS tables instead of 5, all feeding the dashboard; 380 tests (404 before
  the review); every gold table identical to before on the real data

Still open (not done yet; in order of value):
- [x] **README.md shortened** (2026-11-13) from ~5,300 words (longer than the 5,000-word
      report) to ~1,650: what it is, "Start here", the documents, concepts, both
      diagrams, the six phases, a quick start, configuration, limitations, sources.
      Reference parts that repeated other files now only live there: commands in
      INSTRUCTIONS.md, pages in dashboard/README.md, tables and scripts in the phase
      READMEs. Facts that were only in the README were moved, not dropped: Docker's
      minimum machine, `HOST_UID`, reusing an Ollama model (INSTRUCTIONS §6); the
      lakehouse layout and sizes, the backtest command (§4); why `register_existing_data`
      is needed (§5); the palette note (dashboard/README.md)
- Decision (2026-11-13): **this file is not shortened.** The finished tasks stay, so it
  remains a searchable log of what was worked on and why, also after the project and for
  the teacher
- [x] **One place per fact** (2026-11-13). The test count was in 12 files and the slides,
      the memory figures in 7, the table counts in 5; the test count alone changed four
      times during the review. Approach, by kind of document:
      - Reference documents (README, PROJECT, INSTRUCTIONS, cloud_design,
        privacy_and_risks) link instead of repeating: the test count lives in
        tests/README.md, silver KVK's memory in docs/requirements.md (NFR-7), Docker's
        minimum machine in INSTRUCTIONS §6, the table counts in the phase READMEs. The
        Dagster asset descriptions compute their table count from the lineage
      - Documents that are read on their own (the report, Q&A, GenAI section,
        requirements) keep the numbers, and `tests/test_doc_numbers.py` checks them: it
        fails and names the files when the stated number of tests, or the report's
        number of lineage columns, differs from the real one. The slides can't be read by
        a test: they are on the "Before submitting" list below
      - Settings (schedules, retention, risk-index window, freshness limits) stay where
        they are explained, now with their source: `config.yaml`, `orchestration/dagster.yaml`
        or `checks/freshness.py`. Measured results (1.9M companies, 90%, 440 backtest
        cases) are the project's findings and are repeated on purpose
- [x] **CBS freshness limits: a false warning every quarter** (2026-11-13). Found while
      looking at the limits written twice in the code (`MAX_MONTHS` in
      `checks/freshness.py`, 4 and 15 months; `MAX_AGE` in `checks/cbs.py`, 122 and 456
      days). On the real data, Dagster's freshness check failed for 80072NED: its newest
      quarter (2026 Q2) ended 4.5 months ago, because CBS publishes a quarter ~7 weeks
      after it ends (Q2 on 18 August, Q3 expected ~18 November). The two limits were
      not one rule: the lifecycle check measures CBS's last update (interval + slack:
      122/456 days, correct); the freshness check measures the data's age, which also
      contains the publication delay (needs ~6 and ~18 months). Merging them would have
      made the mistake permanent. Fix: both limits in config.yaml as separate settings
      (`cbs.max_data_age_months`: KW 6, JJ 18; `cbs.max_update_interval_days`), with the
      evidence in the comment; the checks take them as arguments; the unused weekly and
      monthly limits dropped; docs point to config.yaml. Tests with the real cases
      (80072NED on 2026-11-13, 86009NED just before its April release)
- [x] **Q&A: why does the KVK upload use an LLM?** (2026-11-13) Question 20 (21 since 2026-11-27) in
      docs/qa_practice.md, in its own section: the model only guides and chooses among
      five tools; the checks are Python; loading needs the exact verified file and a typed
      YES; it runs locally; and honestly, it isn't needed (`--inbox`, Dagster), it shows
      model integration with the code and the person deciding. While checking the answer
      against the code: the agent's own gates had no tests (only the Dagster path and the
      tool list did). Added three in `tests/test_kvk_logic.py` (not verified → refused;
      anything but YES → nothing written; file changed after verification → refused);
      each fails when its gate is removed from the code (checked by breaking each gate)
- [x] **The lineage in three generated formats** (2026-11-13). All three come from
      `tools/lineage.py` and a test keeps them up to date, so they couldn't drift; the
      question was whether each adds something. Kept: `docs/lineage_explorer.html`
      (interactive, offline, used in the demo) and `docs/lineage.md` (tables and the 18
      diagrams; the only form GitHub shows, so the teacher can read it there). Removed:
      `docs/lineage.html`, the same 18 diagrams as lineage.md on one web page, which also
      needed the internet to draw them; with its generator `html()` (~55 lines). The
      lineage is still shown in the explorer, lineage.md, the Dagster UI (column
      descriptions) and the dashboard (column tooltips)
- [x] **Inspector and viewer** (2026-11-13): checked, both kept. They answer different
      questions: `inspect_lakehouse` is the health check of the whole lakehouse (missing
      or empty tables, quarantine, failed runs, tables from different runs; exit code 1,
      used by tests and the demo checklist); `lakehouse_viewer` looks inside one table
      (rows, data quality per column, history). The only shared code is finding the Delta
      tables (~5 lines), not worth coupling a browser app to a terminal script. Their
      roles are now stated in INSTRUCTIONS §4. Found on the way: `tools/__init__.py`
      listed 4 of the 8 tools; fixed
- [x] **`--cleanup-scope` kept** (2026-11-13). It was needed twice in this review, to
      remove 81644NED and 83130NED from the real lakehouse, and has a dry run and four
      tests. Using it showed a gap: it cleans bronze only, and the silver tables of a
      removed source (`dim_region`, `fct_establishment_count`) stayed behind unnoticed:
      the inspector reported missing tables, not extra ones. Now
      `tools/inspect_lakehouse.py` warns about silver and gold tables no pipeline writes
      any more, with the folder to delete (`leftover_tables`, a warning, not a problem:
      they do no harm, but hold stale data that looks current). Test in
      `tests/test_delta.py`; INSTRUCTIONS §7 explains it

Second review (2026-11-20, with Claude, at the author's request: *"be critical"*, after
the review above was applied). Two findings fixed, at the author's choice; checked on a
copy of the real lakehouse first (the other six gold tables identical), then on the real one:
- [x] **Small KVK groups could be worked out by subtraction** (privacy, R7 / NFR-11).
      `gold_kvk_context` has BV, NV and 'all' per section; with 'all' and BV shown, a
      hidden NV is all − BV (6 of the 8 hidden cells on the real data, e.g. B: 778 − 773
      = 5). And the page's table view showed every row whatever the toggle said. Now gold
      itself has no numbers for small groups, and hides the smallest other legal form
      when exactly one is small ("secondary suppression"); new column `is_suppressed`
      (16 of 64 rows: 10 small, 6 to protect them). A median age of fewer than 10
      companies is empty too. The toggle is gone: there is nothing left to show
- [x] **Silver KVK took the last file loaded, not the newest** (`newest_batch`; also the
      freshness check and KVK retention). KVK always serves the same file name, so a
      second download becomes "... (1).zip"; `--inbox` loads the newest first, and the
      next run then loads the older one, which silently became "the newest" in silver,
      gold and the freshness check. Now all three order by KVK's file date (else the
      upload day) through one helper, `kvk_agent.by_snapshot_date`; verifying a file
      older than the newest snapshot gives a warning (it is still kept as history)

**Nice to have** (found in the second review, 2026-11-20; not needed for the
assignment; most valuable first). All done the same day, at the author's request, in
two rounds: items 1-5 first ("or else it might be too much at once"), then 6-9. Each fix
has a test that fails on the old code (checked):
- [x] **A quarantined CBS batch looked like "nothing new" in Dagster.**
      `orchestration/definitions.py` (`cbs_bronze_asset`) ignored `summary["quarantined"]`:
      when every new period failed its checks, the run was green and logged "No new CBS
      data"; the failure was only in the log and in `lakehouse/quarantine/`. Done: a
      quarantined batch now fails the run (`dg.Failure`, red in the UI). The good data of
      the same run is recorded first, so silver is still rebuilt from it (a test checks
      both, including that the automation then requests silver_cbs)
- [x] **CBS revisions were only fetched when a period's status changed.** The request key
      was period + status (`pipeline/bronze/cbs.py`). If CBS revised a provisional quarter
      and it stayed "Voorlopig", bronze never fetched it again (checked 2026-11-20: 2026 Q1
      of 80072NED was not revised in the 17 November release, so nothing was stale). Done:
      the key of a provisional period also holds `TableInfos.Modified` (`period_key`), so
      after each CBS release the few provisional periods are fetched again; final periods
      are still asked only once (a correction of a final figure needs `--force`). On the
      next real run every provisional period is fetched once more, because its key format
      changed; that is expected
- [x] **Profile page: 39 comparisons per group, no correction for multiple testing.**
      At 95%, about 2 of 39 measures look different by chance alone (the real data flags
      a median of 11, so most are real), and "N measures differ beyond the margin of
      error" overstated the certainty. Done: the page says how many measures were
      compared and how many would differ by chance alone (`data.chance_differences`,
      computed, not a fixed 39), and that several differences pointing the same way are
      stronger evidence than one. No stricter level (Bonferroni): it would hide real
      differences in a descriptive page
- [x] **`config.local.yaml` was not in `.dockerignore`** (only in `.gitignore`), so
      `COPY . .` would bake a developer's local overrides into the image. Done: added
- [x] **Docker images had moving tags** (`ollama/ollama:latest`, `postgres:16-alpine`,
      `python:3.12-slim`), while the Python packages and Trivy are pinned exactly. Done:
      `python:3.12.15-slim-trixie` (= the local .venv), `postgres:16.15-alpine3.24`,
      `ollama/ollama:0.40.14`: tags a few weeks old, the rule already used for Trivy.
      `tests/test_config.py` fails on a moving tag and on a missing `.dockerignore` line.
      Not built locally (Docker wasn't running): GitHub's docker-build job checks the
      image on the next push
- [x] **The 'final' risk index used provisional business counts.** Its basis ends at the
      latest final quarter (2025 Q4), but `_business_counts` (`pipeline/gold/build.py`)
      took the newest 81589NED quarter (2026 Q4, Voorlopig). Done: basis 'final' takes
      the latest *final* count quarter. On the real data that is 2024 Q4 (CBS finalises
      81589NED late), so the final view's counts are two years old; the explanation names
      the quarter. Real gold rebuilt: only the 32 'final' sector rows of gold_risk_index
      changed (counts, their quarter, the explanation); the other six tables identical
- [x] Nit: `dashboard/views/overview.py` checked `change_vs_last_year_pp is None`, but a
      missing value arrives as NaN/NA, never None. The test showed what the page would
      then say: "<NA> pp vs a year earlier" (not "+nan" as guessed). Done: `pd.isna(...)`
- [x] Nit: `backup.keep: 0` would delete the backup that was just made
      (`tools/backup.py`, `backups()[keep:]` includes it). Done: refused (`keep` must be
      at least 1), before anything is written
- [x] Nit: `write_bronze` (`pipeline/bronze/cbs.py`) deleted a period's old rows and
      appended the new ones in two commits, so a reader in between saw the period missing.
      Done: one commit, an overwrite limited to the period by a predicate (deltalake
      supports it together with new columns, `schema_mode="merge"`, tried first)

Third review (2026-11-26, with Claude, at the author's request: *"check if there are
still some optimizations"*; review only, no code changed during it). The code was
already tuned where it matters most (KVK column selection and categories, the SBI logic
once per distinct value, gold's partial KVK read, monthly compaction and vacuum). Found,
most valuable first; the author chose to log the four "worth doing" items and start with
the first:
- [x] **Silver KVK is rebuilt when nothing it reads has changed.** `silver_kvk` depends on
      `silver_cbs` (for the crosswalk), so every new CBS quarter rebuilds all 1.9M KVK
      rows, also when the KVK file and the crosswalk are the same. Seen on the real
      lakehouse: `silver/kvk_company` at Delta version 15, 5 files on disk for 1 live one
      (~114 MB until vacuum). Done (2026-11-26): `kvk.unchanged_since` skips the rebuild
      (nothing written, no run logged) when the last successful run read the same newest
      batch_id and the same crosswalk batch_id (newly recorded in the run's inputs; the
      crosswalk's Delta version changes on every silver CBS run, its batch doesn't), ran
      the same committed code, and kvk_company still holds that run's rows. Uncommitted
      ('-dirty'), missing or Docker's default 'unknown' code version: always rebuilt.
      A changed KVK column name in config.yaml isn't compared: `--force` (new). Not a
      skippable Dagster asset like cbs_bronze: tried first in a scratch test, and a
      skipped asset also skips gold in the same run, so gold would miss the new CBS
      quarter; silver_kvk still reports a materialization, with the previous run_id.
      Tests: the conftest pins the code version (the real one ends in '-dirty' while
      editing); 9 new in `tests/test_kvk_silver.py` and 1 in `tests/test_orchestration.py`
      (gold still runs), 417 in total; breaking each condition fails its tests (checked).
      On a copy of the real lakehouse: the first run rebuilds once (older run-log rows have
      no crosswalk batch), 13.7 s and 1.6 GB peak; the next run skips, 0.9 s and 0.35 GB;
      the rebuilt table equals the live one except run_id (1,932,588 rows)
- [x] **Dropped (2026-11-26, the author's decision, after the measurement below).**
      **The KVK file is read about four times per upload.** `inbox_files`
      (`pipeline/bronze/kvk_agent.py`) hashes every inbox file on every call (cache by
      path, size and modification time); `testzip()` in `checks/kvk.py` decompresses the
      whole zip, which reading the CSV to the end already checks (its CRC); a rejected
      file is hashed again in `checks/quarantine.content_sha256` (pass the hash in).
      The re-hash in `_ingest` stays: it checks the file didn't change after verification.
      **Measured before changing anything (2026-11-26), on the real file: not worth it.**
      The KVK zip is 13 MB (the review assumed hundreds): SHA-256 0.1 s, `testzip` 0.3 s,
      `inbox_files` 0.4 s (with reading the batch log), `check_file` 5.1 s in all, almost
      all of it the row checks on 1,932,588 rows, which must read every row anyway. The
      extra reads cost ~0.4 s on a monthly, manual upload; a hash cache and replacing
      `testzip` by catching CRC errors while reading would add code and a failure path
      for that. Recommendation: drop it (the author decides). Found on the way: no test
      covers a corrupt zip (`find_csv`'s "Zip is corrupt" error)
- [x] **`_blank_to_null` turns categories back into 1.9M strings**
      (`pipeline/silver/kvk.py`): `astype("string")` first, then strip. On a category
      column `.str.strip()` runs once per distinct value. Measure peak memory before and
      after (as for the 2.3 -> 1.3 GB change, NFR-7).
      Done (2026-11-26), in two steps, each measured on the real data (build only, read
      only; then a full run on a copy of the lakehouse):
      1. `_blank_to_null` cleans each distinct value once and keeps the column a
         category. Build 10.4 -> 4.1 s, same output. But it broke 3 tests: the SBI
         lookup (`codes.map(...)` then `.where(...)`) got a category column back *for
         some data only* (not for the real data), which refuses a new value ("none")
      2. So the SBI lookup now goes explicitly through the category codes (one row per
         distinct value plus one for "no main activity"), and its text columns stay
         categories too. The output type no longer depends on the data
      Real data, building kvk_company: 10.4 s -> 3.5 s, peak 1.55 -> 1.32 GB, the
      DataFrame 1,311 -> 349 MB; output identical (schema and every value). Full run on a
      copy: 13.7 s / 1.63 GB -> ~8-10 s / 1.48 GB; the published table equals the live one
      except run_id. NFR-7, the report and the Q&A now say 1.5 GB (they said 1.74 GB,
      measured 2026-11-11).
      Found on the way: a KVK file without the optional main-activity column stopped the
      run (an empty classification has no columns), also in the old code; fixed
      (`SBI_COLUMNS`). Gold (`build_kvk_context`) now turns `sbi2008_section` and
      `legal_form` into plain text first: `fillna("unknown")` fails on a category, and
      grouping by a category would add sections with 0 companies (and change the
      suppression). Only in-memory input (the lineage tests) had categories; all seven
      gold tables built from the real silver are identical with the old and new code.
      3 new tests (420): categories and plain text give the same table; the text columns
      stay categories; a file without main activities. The last two fail on the old code;
      the first guards against step 1's bug
- [x] **Gold reads more of `kvk_company` than it uses** (`pipeline/gold/build.py`,
      `PARTIAL_READS`): filter `is_active == True` in the Delta read (gold drops the other
      rows straight away), and read the low-cardinality text columns as categories
      (`legal_form`, `sbi2008_section`, `batch_id`, `run_id`).
      Done (2026-11-26): both, in `PARTIAL_READS` and `read_silver`. Real data, gold
      built read-only: 1,284,204 of 1,932,588 rows read; the KVK frame 653 -> 109 MB
      (pandas' "deep" size); peak while reading 0.79 -> 0.76 GB, for the whole build
      1.07 -> 1.00 GB; all seven gold tables identical. A modest gain: most of gold's
      peak is reading `fct_business_count` (541,268 rows, 328 MB), and the time is in
      item 5 below. The test of the partial read now also checks the rows (a missing
      `is_active` counts as not active, as before), the categories and the run_id check;
      it fails on the old code
- [x] **Item 5 (found while measuring item 4): `gold_business_context` takes 11 of gold's
      ~14 s.** `build_business_context` (`pipeline/gold/build.py`) counts missing values
      with a Python `lambda` in `groupby().agg`, called once per group (~166,000 groups);
      the other aggregations run in pandas' compiled code. Measured on the real data
      (scratch script, no code changed): the lambda 8.1 s, a vectorised count (a column
      `count.isna()`, summed) 0.08 s, the same result.
      Done (2026-11-26, at the author's request): a column `_missing` summed like the
      other aggregations. Real data, gold built read-only: 13.3 s -> 2.5 s, peak the same
      (~1.0 GB); all seven gold tables identical. Covered by the existing
      `test_business_context_bands_and_missing_classes` (a band with a missing class
      stays empty, not undercounted)

Fourth review (2026-11-27, with Claude, at the author's request: *"how well are SOLID
principles applied?"*; review only, no code changed during it). SOLID is written for
classes; this code is mostly functions, so it was applied in spirit. Verdict: clear
responsibilities and good extension points; the weakest principle is dependency
inversion (modules read the global settings and fixed paths when imported).
Done well, no action: open/closed (CBS endpoints from config, `run_pipeline` takes a
`build` function, checks return `CheckResult` lists, gold's `PARTIAL_READS`); Liskov
(only `ConfigError(ValueError)` and `RunFailed(RuntimeError)`, both sound). Good
examples of dependency inversion already in the code, worth naming in the report:
`_ingest(path, confirm, confirmed_by)` (the human gate passed in), silver CBS
`build_all(read=..., read_ref=...)`, `run_pipeline(..., root, run_log)`, dashboard
`read_table(..., root=None)`, `build_risk_index(t, settings_=None)` (since the same
day `build_risk_index(*, <tables>, settings_=None)`).
Open, most valuable first (the author decides):
- [x] **Worth doing: split `pipeline/bronze/kvk_agent.py`** (single responsibility). It
      holds the Ollama chat loop, the LLM tool definitions, the keyboard confirmation,
      path cleanup, Delta writes and the command line. Dagster calls
      `ingest_confirmed_file` from a module named "agent". Idea: an ingest module
      (verify, `_ingest`, `write_batch`, `write_log`, `VERIFIED`) and a thin agent module
      that only wraps it as LLM tools. Keep the test that the model can't call
      `ingest_confirmed_file`.
      Done (2026-11-27, at the author's request): new `pipeline/bronze/kvk.py` (named like
      `cbs.py` and `reference.py`) holds the config, verification (`verify`, returns a
      dict), the human gate (`confirm_at_keyboard`, was `_confirm`), `ingest` (was
      `_ingest`; still takes `confirm` as a parameter), `ingest_confirmed_file`, the Delta
      writes, the batch-log helpers and the command line without an LLM.
      `kvk_agent.py` (208 lines, was 536; `kvk.py` 406) keeps only the five tools (JSON wrappers around
      `kvk`), `TOOLS`, `SYSTEM_PROMPT`, the chat loop and `--model`. Dependencies now run
      one way: the agent imports `kvk`, `kvk` doesn't know the agent; Dagster, silver KVK
      and maintenance import `kvk` only, so they no longer load the agent module.
      **Command changed:** `python -m pipeline.bronze.kvk --inbox` / `--file <path>`
      (was `kvk_agent --inbox` / `--file`); the chat is still `python -m
      pipeline.bronze.kvk_agent` (also in docker-compose, unchanged). Updated:
      INSTRUCTIONS.md, README.md (layout, diagram, quick start), pipeline/bronze/README.md,
      docs/PROJECT.md, docs/qa_practice.md (evidence names), docs/requirements.md (FR-4),
      the run order above. Not in the slides or the report (checked). Tests: the
      ingest tests call `kvk` directly, the tool and gate tests go through `kvk_agent`;
      the safety net in conftest checks both modules. Still 420 tests, all passing; ruff
      clean; Dagster's definitions load
- [x] **Worth doing: share the batch-log helpers** (duplication). `ingested_hashes` and
      `remove_orphan_rows` exist in both `pipeline/bronze/reference.py` and
      `kvk_agent.py`; the SHA-256 and header-normalising helpers also in `checks/kvk.py`
      (`reference.py` has its own `_sha256`, `_norm`). One module (e.g.
      `pipeline/bronze/batchlog.py`) taking the table paths as arguments.
      Done (2026-11-27, at the author's request), in two modules:
      1. `pipeline/bronze/batchlog.py`: `ingested_hashes(log_table)` and
         `remove_orphan_rows(data_table, log_table)` (now returns the removed batch_ids
         and logs a warning; KVK's copy used `print`). The tables are arguments: the
         first code here that follows the "folders as parameters" item below.
         `kvk.py` and `reference.py` keep a one-line `ingested_hashes()` for their own
         log (the tests replace it), and call `remove_orphan_rows` directly
      2. `checks/files.py`: `sha256(path)` and `norm(name)`. In `checks/`, not
         `pipeline/`, because `checks/kvk.py` needs them and `checks/` doesn't import
         from `pipeline/`. It replaces four copies of the file hash: `checks/kvk.py`,
         `reference.py`, the file branch of `checks/quarantine.content_sha256`, and (via
         `checks.kvk`) bronze KVK. `norm` now always does `str(name)` first, as
         reference's copy did (harmless for KVK's text headers)
      No behaviour change otherwise. Still 420 tests, all passing; the orphan cleanup is
      covered through reference
      (`test_rows_of_an_unlogged_batch_are_removed_before_the_next_load`); KVK has no
      test of its own for it (there was none before either). Docs: bronze README,
      docs/PROJECT.md (layout)
- [x] **Gradually: pass folders as parameters instead of module constants** (dependency
      inversion). Every pipeline module computes `BRONZE_ROOT`, `GOLD_ROOT`, `RUN_LOG`,
      `ENDPOINTS`, ... from `settings` at import; `tests/conftest.py` needs ~40
      `monkeypatch.setattr` calls to point them at a temporary folder, and a forgotten
      one lets a test touch the real lakehouse. Step 1: a parameter with the constant as
      default (`def read_silver(names, ..., root: Path = SILVER_ROOT)`), starting with
      gold `read_silver` and the bronze writers. Possible step 2: one small `Paths`
      dataclass built from settings, passed down from `run()`/`main()`.
      **Step 1 done for silver and gold** (2026-11-27, at the author's request; bronze
      still open):
      - `run(lakehouse=None)` in `pipeline/silver/cbs.py`, `pipeline/silver/kvk.py` and
        `pipeline/gold/build.py`: one argument, another lakehouse folder (e.g. a copy to
        try a change on, as done by hand several times in the third review); `run()`
        works out bronze / silver / gold / run log from it and passes them down. Without
        it, everything is as before (Dagster and the command line pass nothing)
      - the readers take the folder they read as `root=None`: silver CBS `read_bronze`,
        `read_reference`; silver KVK `read_kvk_bronze`, `newest_batch`, `read_crosswalk`,
        `crosswalk_batch` (plus `build_all(inputs, lakehouse)` and
        `unchanged_since(lakehouse)`, which read several places; helper `_folders`);
        gold `read_silver`, `read_inputs(inputs, silver_root)`
      - the default is `None`, resolved to the module constant at call time, not
        `root: Path = SILVER_ROOT`: a default is fixed when Python defines the function,
        so the patches in `tests/conftest.py` would not reach it
      - the module constants stay, as defaults, and so do their conftest patches: the
        safety net there (no module Path may point at real data) checks them. Removing
        the patches needs step 2 (no folder constants per module)
      - tests: no new test (still 420); two end-to-end tests now also build in a copy of
        the test lakehouse and check that only the copy changed:
        `test_gold_run_from_bronze_to_gold` (silver CBS and gold) and
        `test_a_run_builds_only_the_newest_upload` (silver KVK, with a newer upload in
        the copy only). Checked that they catch a misrouted folder: each of gold's run
        log, silver CBS's silver folder and silver KVK's KVK bronze, silver and run log
        pointed back at the configured lakehouse makes a test fail. Not caught: silver
        KVK's `unchanged_since` reading the crosswalk batch from the configured silver
        (the copy's crosswalk is the same, so the answer is too)
      Next, when bronze is touched anyway: `pipeline/bronze/kvk.py` (16 uses of its
      folder constants), `reference.py`, `cbs.py`; `batchlog.py` already takes its tables.
      **Step 1 done for bronze too** (2026-11-27, at the author's request), the same way:
      - `pipeline/bronze/cbs.py`: `run(..., lakehouse=None)` and `cleanup_scope(...,
        lakehouse=None)`; helper `_folders` (bronze, ingestion log, quarantine);
        `done_keys(log_table)`, `write_bronze(..., root)`, `log_success(..., log_table)`,
        `quarantine_batch(..., quarantine_root)`, `ingest_table_infos(..., lakehouse)`
      - `pipeline/bronze/reference.py`: `ingest(path, source_url, lakehouse=None)`; helper
        `_folders`; `ingested_hashes(log_table)`, `write_batch(..., data_table,
        log_table)`, `write_log(..., log_table)`. **Fixed on the way:**
        `download(url, dest_dir=DOWNLOAD_DIR)` had exactly the trap described above (the
        default was fixed when the module loaded, so the test patch of DOWNLOAD_DIR never
        reached it). No test downloads, and Dagster means the real inbox, so it did no
        harm; now `dest_dir=None`
      - `pipeline/bronze/kvk.py`: `verify(file_path, lakehouse=None)`, `ingest(...,
        lakehouse=None)`, `ingest_confirmed_file(..., lakehouse=None)`; helper `_folders`;
        `ingested_hashes`, `newest_snapshot_date`, `list_batches`, `inbox_files`,
        `newest_new_inbox_file` take `log_table`; `write_batch(..., data_table,
        log_table)`, `write_log(..., log_table)`. The inbox stays INBOX: it is a setting
        of its own (paths.inbox), not part of the lakehouse. **Changed protocol:** the
        human gate is now `confirm(verification, batch_id, table)`, so
        `confirm_at_keyboard` shows the table the rows really go to (with a lakehouse
        argument it isn't the configured one); Dagster's gate is `lambda v, batch_id,
        table: True`. The agent and the command line pass nothing: as before
      - tests: still 420; fakes in `tests/test_bronze_logic.py` and
        `tests/test_kvk_logic.py` take the new arguments. Three existing tests also run
        into a second, empty lakehouse and check that data, log and quarantine go there
        and the configured lakehouse is untouched:
        `test_quarantined_period_is_cleaned_up_after_cbs_fixes_it` (CBS),
        `test_loading_the_same_file_twice_adds_nothing` (crosswalk),
        `test_dagster_ingest_needs_the_exact_file_name_as_confirmation` (KVK). Checked
        with 15 deliberate misroutings (each folder or table of each module pointed back
        at the configured one): all 15 make a test fail (the first try missed KVK's rows
        going to the configured data table; the KVK test now checks where the rows are)
      Step 1 is now done for every pipeline module. Not done (step 2, optional): no
      folder constants per module, so the ~40 patches in `tests/conftest.py` could go.
      The tools (`tools/maintenance.py`, `backup.py`, `inspect_lakehouse.py`) and
      `dashboard/data.py` were not part of this item
      **Step 2 done** (2026-11-27, at the author's request):
      - new `pipeline/common/paths.py`: the lakehouse layout in one place. `Lakehouse(root)`
        (frozen dataclass) has the folders and tables as properties (`bronze`, `silver`,
        `gold`, `run_log`, `quarantine`, `cbs_log`, `kvk_bronze`, `kvk_data`, `kvk_log`,
        `reference_bronze`, `crosswalk`, `reference_log`); `lakehouse(root=None)` gives
        it for a folder, or for the configured one (paths.lakehouse) **read from the
        settings each time it is called**; `inbox()` and `backup_dir()` likewise
      - no module keeps a folder constant any more: gone from bronze (cbs, reference,
        kvk), silver (cbs, kvk), gold, `runlog`, `dashboard/data.py`, `tools/maintenance.py`
        (`BATCH_LOGS` is now `batch_logs()`), `tools/backup.py`; the viewer and Dagster's
        definitions use `paths` too. Step 1's `lakehouse=None` parameters and `_folders`
        helpers now resolve through `paths.lakehouse(lakehouse)`. KVK's inbox is
        `kvk.inbox_dir()` (was `INBOX`)
      - `tests/conftest.py`: three settings (lakehouse, inbox, backup path) instead of ~40
        `monkeypatch.setattr` calls; a module added later can't be forgotten. Safety nets:
        the real folders are read once when conftest loads (`REAL_DATA`), before any test
        changes the settings; before and after every test, `paths.lakehouse()`,
        `paths.inbox()` and `paths.backup_dir()` must be outside them, and so must any
        Path a module holds (the old scan, kept, so a folder constant added back is
        caught); the session-wide refusal of Delta writes to real data is unchanged
        (now from `REAL_DATA`). Checked with a temporary probe test (deleted): inside a
        test every folder is the temp folder; `monkeypatch.undo()` and a module path
        into real data are both reported
      - tests: ~130 references (`g.GOLD_ROOT`, `k.DATA_TABLE`, ...) now read
        `paths.lakehouse().gold`, `.kvk_data`, ...; two tests that patched a constant by
        name: the KVK fixture's leftover `LOG_TABLE` patch removed (conftest isolates),
        and the silver KVK copy check points the setting at the copy for its upload.
        Still 420 tests, all passing first time; ruff clean
      - checked outside the tests: Dagster's definitions load; `python -m
        tools.inspect_lakehouse` reads the real lakehouse ("problems: none"); all seven
        gold tables built in memory from the real silver are identical to before. A
        `LAKEHOUSE__PATHS__LAKEHOUSE` override (Docker) works as before, now also after
        import
      Docs: tests/README.md (safety nets), docs/PROJECT.md, README.md and
      `pipeline/__init__.py` / `pipeline/common/__init__.py` (layout)
- [x] **Optional: explicit inputs for the gold builders** (interface segregation). Each
      `build_*` in `pipeline/gold/build.py` takes `t` (all silver tables), so what it
      really reads is hidden; silver CBS builders already name theirs
      (`build_fct_absence_rate(data, mapping)`).
      Done (2026-11-27, at the author's request): every builder (and `_relative_risk`,
      `_survey_headline`, `_business_counts`) names the silver tables it reads as its
      parameters, each called after its table and keyword-only (so two DataFrames can't
      be swapped by position), e.g. `build_absence_by_sector(*, fct_absence_rate,
      dim_sector, dim_period)`. `kvk_company` defaults to None (optional table).
      `BUILDERS` maps each gold table to its builder; `build(builder, t, **options)` picks
      from `t` the tables a builder's parameters name (as Dagster does with asset
      parameters); `build_all` is now one line over `BUILDERS`. A missing table raises a
      TypeError that names it. Callers: the tests, `tools/backtest_risk.py` (via `build`);
      one test calls `build_kvk_context(kvk_company=..., dim_sector=...)` directly, which
      shows the explicit form. Checked: 420 tests pass, ruff clean; on the real silver
      (read-only, in memory) all seven gold tables from the old and the new code are
      identical (`assert_frame_equal`; 936 to 166,544 rows).
      Possible later (not done: it would add a test and change the counted 420): check
      that each builder's parameters match the silver tables named in
      `tools/lineage.py` for its gold table
- [x] **Optional: a `_risk_row` helper in `build_risk_index`** (single responsibility):
      windowing, scoring, trend fit, merge and explanation are one function; one row per
      group in its own function is easier to read and test.
      Done (2026-11-27, at the author's request): `_risk_row(g, latest, minimum, rising)`
      (`pipeline/gold/build.py`) returns one group's numbers and verdict: the 4-quarter
      averages and relative risk, the band, the (provisional) quarter counts, the
      assessment and the trend; "too few quarters" returns early. `build_risk_index`
      keeps the loop over the two bases and the groups in the window, the identity
      columns (basis, period, group, SBI code, name), the business counts and the
      explanation. Checked: 420 tests pass, ruff clean; on the real silver (read-only,
      in memory) all seven gold tables and the backtest (494 anchor-group pairs) are
      identical with the old and the new code. (Checked on the way: the Q&A's "440
      cases" is the backtest's higher 221 + lower 219, so it still matches the 494 of the
      report and gold's README.) No test of `_risk_row` on its own: the risk index tests
      (`test_relative_risk_band_and_assessment` and others) cover it through
      `build_risk_index`
- [x] **Optional: `pipeline/bronze/cbs.py` (665 lines)**: move the HTTP part
      (`make_session`, `fetch_all`) to its own module.
      Done (2026-11-27, at the author's request): `pipeline/bronze/odata.py` (59 lines)
      holds `make_session` (retries on 429/5xx), `fetch_all` (nextLink or $skip paging,
      a pause between pages) and `PAGE_SIZE`, `PAUSE_SECONDS`. `cbs.py` (643 lines; it
      also grew a little with the folder parameters) decides what to request and where
      it goes; it imports both functions by name, so the tests that swap
      `cbs.fetch_all`/`cbs.make_session` for fakes are unchanged. Changed with it:
      `tests/conftest.py` sets `odata.PAUSE_SECONDS` to 0 (was `cbs`; without that the
      tests would wait between fake pages, run time is unchanged at ~72 s), and the two
      paging tests in `tests/test_bronze_logic.py` call `odata.fetch_all` and patch
      `odata.PAGE_SIZE`. Checked: 420 tests pass, ruff clean, the live test
      (`pytest -m live`, real CBS API) passes, and `python -m pipeline.bronze.cbs
      --dry-run` plans against the real API as before (63 requests already in bronze;
      it also shows CBS has newer 81589NED quarters, which the next real run fetches).
      Docs: bronze README, docs/PROJECT.md (layout)
- [x] **Optional (Liskov, small):** a missing optional table comes back as `pd.DataFrame()`
      without columns (gold `read_silver`), so each consumer checks for it; an empty frame
      with the expected columns would make "missing" behave like "no rows".
      Done (2026-11-27, at the author's request), in gold only (as the item says):
      `no_rows(name)` (`pipeline/gold/build.py`) gives a table without rows but with the
      columns gold reads from it (`PARTIAL_READS`); `read_silver` returns that for a
      missing optional table (kvk_company before silver KVK), and `build_kvk_context`
      uses it when no kvk_company is given. Its own empty result now has its columns
      (`KVK_CONTEXT_COLUMNS`, also used for the normal result, so there is one list).
      **Bug found on the way:** `build_kvk_context` checked for "no rows" before
      filtering on active companies, so input with only inactive companies crashed
      (`IndexError` at `snapshot_date.iloc[0]`; confirmed on the old code). It can't
      happen in a real run (gold reads active companies only), but the check now comes
      after the filter. Test: the existing `test_kvk_context_empty_without_silver_kvk`
      now checks missing, no rows and only inactive (columns and no rows); it fails on
      the old code. Still 420 tests; all seven gold tables identical on the real data.
      Not changed: silver CBS also returns `pd.DataFrame()` for a missing bronze table,
      but its columns come from CBS's metadata (no fixed list to give), and its builders
      handle empty input explicitly; the dashboard's and Dagster checks' empty frames
      are meant to be reported as empty
- Leave as is: no classes or abstract base classes just to look "more SOLID"; that would
  make this code worse

**Tests not added yet** (found during the fourth review's changes, 2026-11-27; skipped
then only because a new test changes the counted 420). Adding one means: update the
test count where `tests/test_doc_numbers.py` checks it (report, Q&A, GenAI section,
requirements, tests/README.md), the slides by hand (slide 9 and its notes, see "Before
submitting"), and export the report again. Adding them together needs one round of
updates:
- [x] **KVK: rows of an unlogged batch are removed before the next load**
      (`tests/test_kvk_logic.py`). `pipeline/bronze/batchlog.remove_orphan_rows` is
      tested only through the crosswalk
      (`test_rows_of_an_unlogged_batch_are_removed_before_the_next_load` in
      `tests/test_reference.py`); KVK never had a test of its own. Idea: write KVK rows
      with a batch_id that is not in the batch log, ingest a file, check only the logged
      batch's rows remain
- [x] **Silver KVK in a copy: the crosswalk batch is read from the copy**
      (`tests/test_kvk_silver.py`). The copy check in
      `test_a_run_builds_only_the_newest_upload` doesn't catch `unchanged_since` reading
      the crosswalk batch from the configured silver instead of the copy, because both
      crosswalks are the same. Idea: give the copy's `map_sbi2008_sbi2025` another
      batch_id; then `unchanged_since(copy)` must be None (as an extra check in that test
      it wouldn't change the count)
- [x] **Gold builders read what the lineage says** (`tests/test_lineage.py` or
      `tests/test_gold.py`). Each builder's parameters (`pipeline/gold/build.py`,
      `BUILDERS`) are the silver tables it reads; `tools/lineage.py` names the silver
      sources of each gold table's columns. A test that compares the two keeps code and
      documentation in step: a builder that starts reading a new table without the
      lineage saying so (or the other way round) fails

All three done (2026-11-27, at the author's request), together, so the numbers were
updated once:
- `test_rows_of_an_unlogged_batch_are_removed_before_the_next_load`
  (`tests/test_kvk_logic.py`, new): loads a file, adds its rows again under a batch_id
  that never reached the log (the crash), loads a second file, and checks that only the
  two logged batches remain (3 + 2 rows)
- the copy check in `test_a_run_builds_only_the_newest_upload` (`tests/test_kvk_silver.py`,
  extended, no new test): the copy gets another crosswalk batch (`ref_v21`), so
  `unchanged_since(copy)` must be None while `unchanged_since()` still returns the run
- `test_gold_builders_read_what_the_lineage_names` (`tests/test_lineage.py`, new): per gold
  table, the builder's keyword-only parameters equal the silver tables its columns name in
  `tools/lineage.py` (they already did for all seven)
Each was checked by breaking what it guards (KVK without the orphan removal; silver KVK
reading the crosswalk batch from the configured lakehouse; a gold builder taking a table
the lineage doesn't name): each makes its test fail.
Numbers: **422 tests** (was 420). Updated: the report (twice), Q&A, GenAI section (twice),
requirements (NFR-20), tests/README.md (`test_doc_numbers.py` passes); slide 9 and its
notes in docs/presentatie.pptx (only those two text runs changed in the file; checked
with a render of the slide); the report exported again (`build/rapport.docx`, 4,938
words counted per paragraph from the .docx text, unchanged)

**Before submitting** (the numbers that live in the submitted documents):
- [ ] `pytest` passes; that includes `tests/test_doc_numbers.py`, which checks the test
      count in the report, Q&A, GenAI section, requirements and tests/README.md, and the
      report's number of lineage columns
- [ ] The slides (docs/presentatie.pptx), slide 9: the number and the speaker notes state
      the test count that pytest reports (not checked automatically). Last set on
      2026-11-26: slide and notes say 420 (were 394, 404 and 407; checked with a render
      of the slide). Open until submitting, because any later test changes the number again.
      Set again on 2026-11-27: 422 (the tests of the fourth review; rendered and checked)
      Set again on 2026-12-03: 424 (the Windows tests; rendered and checked)
      Set again on 2026-12-04: 425 (the backtest baseline test of the fifth review;
      rendered and checked)
- [ ] If the data or the code changed since: the measured results quoted in the report and
      the Q&A (silver KVK's memory, 1.9M companies, 90% with a sector, 440 backtest cases)
      still match docs/requirements.md (NFR-7) and gold's README ("Backtest").
      **CBS update on 2026-11-27** (at the author's request): backup first
      (`backups/backup_20261127T091106Z.tar.gz`, 139 MB, verified; `keep: 3` removed the
      one of 2026-10-26); `pipeline.bronze.cbs`: 11 requests (80072NED 2026 Q1–Q3 again,
      CBS revised them and its TableInfos; 81589NED 2025 Q1 – 2026 Q4), 0 failed, 0
      quarantined; silver CBS, silver KVK (rebuilt: the code changed since its last run)
      and gold published; `tools.inspect_lakehouse`: no warnings, no problems. The risk
      index now runs to **2026 Q3** (three provisional quarters). Unchanged: the backtest
      (final figures only: 494 pairs, 221 + 219 = 440), 1.9M companies, 90% with a
      sector, 5 of 19 sections above national (5.5%), size 0.48 / 1.16, the survey (2025).
      Changed, and updated everywhere (the author chose "update all to Q3"): healthcare
      1.40 -> 1.41 (7.7% -> 7.8%, 40% -> 41% more), water and waste 1.24 -> 1.23, public
      administration 1.17 -> 1.18, transport 1.15 -> 1.16, hospitality 0.61 -> 0.60,
      agriculture 0.61 -> 0.62, natural persons in healthcare 88% -> 87% (CBS 2026 Q4);
      **the rising section** is now B Delfstoffenwinning (+0.05/yr, around national), not
      S Overige dienstverlening (now stable, +0.04); and **"final figures only"** no longer
      switches the rising sector: it turns A Landbouw and R Cultuur, sport en recreatie
      from stable to falling and B from around national to lower. Updated: report
      (summary, 5.1, the trend remark in 5.2, conclusion 1, the 87%), slide 6 (number,
      text, "t/m 2026 Q3", and its bar chart: values, order, colours and the embedded
      sheet), slide 6 notes (1,41; three provisional quarters), slide 7 notes (the final
      figures example), slide 10 (41%), the demo script (the switch, what to say, the
      explanation sentence), gold's README (validation, rechecked on the new data:
      healthcare 7.80% in both tables, every relative risk inside its band). Slides 6 and
      10 rendered and checked; report exported (4,945 words, per paragraph). Not changed:
      the worked examples of 2026 Q2 records in docs/bronze_to_silver.md and the lineage
      label example (still real records in bronze).
      Run again at 10:21 the same day (at the author's request): CBS had nothing new
      (fetched 0, 74 already in bronze); silver and gold rebuilt; all seven gold tables
      identical to the 10:11 run except run_id; inspection clean. No document changed
- [ ] Export the report again (`python -m tools.export_report`) and check the word count
      (≤5000) in the Word document. Last exported 2026-11-26, after the third review
      (420 tests, 1.5 GB): ~4,938 words (counted from the .docx text, not by Word); open
      until submitting, because any later change to `rapport.md` needs a new export.
      Exported again on 2026-11-27 (422 tests): 4,938 words. Count the words per paragraph
      with the text pieces joined without spaces: joining every piece with a space splits
      words Word stores in several pieces and gave 4,991 for the same document.
      Exported again on 2026-11-27 after removing "regio" from the silver dimensions in
      section 3.3 (there is no region dimension since 81644NED left on 2026-11-13; found
      while answering "why are facts and dimensions in silver?"): 4,944 words. That
      question is now Q&A question 13 (docs/qa_practice.md, "Data engineering"); the
      questions after it moved up one (21 in all)
      Rewritten the same day: no longer "two common readings" (no source backs a star
      schema in silver as a school of its own). It now says the star schema is usually
      in gold (Databricks, Microsoft) and argues from Databricks' own silver wording
      ("matched, merged, conformed", "Enterprise view", "cross-reference tables") and
      "a recommended best practice but not a requirement". Not renamed: moving the
      tables to gold touches pipeline, lineage, tests, docs and the report for little
      gain. One sentence with the glossary link added to README "The data model"
      Exported again on 2026-12-04 after the backtest baseline (fifth review): 2 sentences
      in section 5.1 and 425 tests: 4,975 words (same counting), 25 below the limit

## Fifth review (2026-12-04): the big picture

At the author's request (*"focus on the big picture; if no changes are needed that's fine
too"*), with Claude. Architecture, layers, configuration and tests: nothing structural
found after four reviews. Two notes, decided by the author to leave as they are:
- KVK is the heaviest part (1.9M rows, the LLM agent, the crosswalk, memory tuning) but
  only feeds `gold_kvk_context`; the risk index takes its business counts from CBS
  81589NED. Removing it would weaken phase 5 (model integration) more than it would gain;
  have one sentence ready for "what does KVK add to the answer?"
- The documentation (~47k words besides this file) is long for ~6k lines of code; the
  README's 20-minute "Start here" path already handles it.

The one change:
- [x] **A baseline for the backtest** (2026-12-04). The backtest's "100%: a *higher* or
      *lower* verdict held a year later in all 440 cases" had nothing to compare with.
      Measured on the real data: the relative risk correlates 0.99 with its own value a
      year later, and a naive rule without the band (above 1 -> higher, below 1 -> lower;
      exactly 1 has no side, 5 pairs left out) is right in 98% of 489 pairs. All 11 of its
      misses are among the 49 pairs the index calls *around national* (78% right there).
      So the 100% is mostly the data's stability; the band's value is that it marks the
      uncertain verdicts. `baseline()` in `tools/backtest_risk.py`, printed by
      `python -m tools.backtest_risk` under the summary; a test on made-up rows with a
      known answer in `tests/test_backtest.py` (425 tests). The test count updated in the
      report, Q&A, GenAI section, requirements, tests/README.md and slide 9 (number and
      notes; rendered and checked). Slide 7's notes only say the verdict "holds a year
      later", without 100%: not changed
- [x] **A sentence or two in the documents** (2026-12-04, right after the baseline):
      gold's README ("Backtest", a bullet with the numbers), report section 5.1 (two
      sentences: "Dat komt vooral doordat verzuim per sector weinig verandert ... de
      bandbreedte wijst dus de onzekere oordelen aan"), Q&A question 2 (the honest
      addition and the 11 misses). Report exported again: 4,975 words. Not changed: the
      README's "Start here" and the executive summary (they state the result, which
      still holds)
- [x] **Docker: building from the reviewer's or the developer's point of view**
      (2026-12-04, the author's question: "where do I see the code version, and why is
      the build arg in the instructions if it isn't needed?"). INSTRUCTIONS.md §6 gave
      only `docker compose build --build-arg CODE_VERSION=$(git rev-parse --short HEAD)`,
      unexplained. Now two cases: to try it out or review it, plain `docker compose
      build`; to keep it running as the developer, the build arg, with what it does (the
      shell runs git first; the image stores the hash because a container has no git;
      the run log shows it in `tools.inspect_lakehouse`; silver KVK can skip its
      rebuild) and what `unknown` costs (silver KVK rebuilds every run). Considered (the
      author's suggestion): the latest hash written in the text. Not done: it would be out of date at the next commit, and a
      wrong hash would claim the tables were built by other code

## Teacher feedback (2026-12-18)

Feedback from Marijn Janssen (by email, in Dutch): "very extensive, from a distance you're
done". He asked for more on: future **maintenance (who? costs!)**, the **business benefits**,
**how the tests were run and their results**, how **security** is set up, how
**traceability (logging)** works, and whether **lock-in** plays a role. Also: submit
through **Canvas**, and a **5-minute presentation** in January. He could not open the
PowerPoint.

- [x] **Report** (2026-12-18), in `docs/rapport.md`:
      4.3 now says how the tests run (`pytest` locally; GitHub Actions on Ubuntu and
      Windows with lint and the Docker build; one live CBS test on request only) and the
      **result** (18 December 2026: 425 passed, ~66 s locally; latest CI runs green);
      4.5 "Herkomst en logging" as a four-step chain (run_id on every row, the run log
      with times, git commit, input versions, outcome and error, bronze as received with
      quarantine reports and the KVK upload log, column lineage) plus Dagster's run logs;
      5.2 benefits per user group (risk management, account managers, product
      development, efficiency and trust); 5.3 split into maintenance who (one owner in
      the data team; hours **not known yet**, so a **pilot** of a few monthly runs that
      measures hours, costs and use, the author's answer), maintenance costs (none
      locally; Azure ~EUR 50-200/month from docs/cloud_design.md section 9, indicative,
      to be confirmed in the pilot), security (as built, plus the two real audit
      findings of October and December, fixed within days) and **lock-in** (open
      formats, open-source tools, containers; the real dependencies are the sources and
      one maintainer). The pilot is also in the management summary and as
      recommendation 5; the pandas 3 recommendation is dropped.
      Note: the author mentioned Azure Synapse; the cloud design uses Container Apps
      (option A), so the report quotes that estimate.
      To stay under 5,000 words (cuts the author agreed to): 4.4 performance shortened,
      the backtest bullet in 5.1 shortened, "stabiliteit is geen zekerheid" in 5.1
      dropped (it is randvoorwaarde 2 in 2.3), and small trims in 1.1, 1.2, 2.3, 3.1
      (two canvas rows), 3.4, 4.1 and 4.2. Exported: **4,979 words** (docx, counted per
      paragraph). Rendered PDF pages 8-11 checked
- [x] **Presentation, 5 minutes** (was: 10 slides ~15 min plus a 5-minute demo).
      Idea from the author: scrollytelling, an HTML page that opens in any browser (the
      teacher could not open the .pptx), plus a PDF for Canvas. The live demo does not fit
      in 5 minutes; keep it for questions.
      Built 2026-12-18: **docs/presentatie.html**, one self-contained file (no internet, no
      libraries), Dutch. Title, five scenes (de vraag; de aanpak; het resultaat; kun je erop
      vertrouwen, which is the teacher's feedback; waarde en advies with the pilot) and
      "Vragen?", 19 steps in all. Arrow down / space = next step, arrow up = back, N =
      speaker notes (spreektekst per step), Home = start. The result scene is a dot plot of
      the relative risk with its band per SBI section, then per size class (one x-scale for
      both), with tooltips and a table view; the dashboard's validated colours, light and
      dark. Numbers from gold_risk_index (basis all, 2026 Q3, run
      gold_20261127T092118894731Z), the same as the report. Checked in Chromium (Playwright
      in a scratch venv, not a project dependency): every step by keyboard in light and
      dark, the notes, no console errors. **docs/presentatie.pdf** is the browser's
      print of the page (A4 landscape, one scene per page, every visual in its final
      state, both charts in scene 3; 7 pages). After a change to the HTML, make the PDF
      again: open it in Chrome or Edge, Print, Save as PDF, landscape, background graphics
      on. tests/test_doc_numbers.py now also checks the page's test count and lineage
      column count (folded into the existing tests, so the count stays 425). README and
      docs/demo.md point to it; the demo is now for the questions afterwards.
      Still for the author: rehearse with a timer (about one minute per scene); the .pptx
      is kept, not updated
- [x] **A source for the Azure costs** (2026-12-18, the author's request). The old
      estimate (~EUR 50-200 a month, docs/cloud_design.md section 9) named no source and
      did not hold up: recalculated from Microsoft's **Azure Retail Prices API**
      (prices.azure.com, West Europe, pay as you go, EUR, retrieved 2026-12-18) with the
      design's own sizes. Container Apps' per-second rates are only exact in USD there (in
      EUR the API rounds them to 0): active vCPU $0.000034/s, idle vCPU and memory
      $0.000004/s, converted with the API's own ratio (requests EUR 0.5105 / $0.56 =
      0.9116); the free grant and when the management fee applies come from the Container
      Apps pricing page and Learn's billing page (read by a web-fetch agent; their price
      cells render client-side, so no numbers there). New: the **three private endpoints**
      (EUR 0.0091/h each, ~EUR 20/month) were missing from the old table; Log Analytics is
      EUR 0 (5 GB/month free). Result: fixed part ~EUR 42; total ~EUR 95 (pilot: UIs scale
      to zero outside 220 working hours, daemon mostly idle), ~165 (daemon billed active),
      ~235 (all always on), ~335 (a 2 vCPU / 4 GiB daemon). Stated as **about EUR 100 to
      250 a month**. Uncertain: how much of the month the Dagster daemon counts as idle
      (below 0.01 vCPU), for the pilot to measure. Updated: docs/cloud_design.md section 9
      (sources, unit prices, calculation, scenarios; jobs instead of an always-on daemon as
      a cheaper option), report 5.3 (the range and "Microsoft, 2026") and appendix A (the
      source), the presentation (step text, card, notes, footer) and its PDF. Report
      exported: **4,985 words** (two repeated sentences cut: "De pilot moet het
      bevestigen." in 5.3, "Het clouddesign beschrijft de stap naar Azure." in 4.4)
- [x] **Word count over the limit** (2026-12-20, found by the author): LibreOffice
      showed **5,063 words** for build/rapport.docx, where the count logged before said
      4,985. The old method (words per paragraph from document.xml) misses what a word
      processor counts too, such as bullet characters and list numbers. **New method,
      matches LibreOffice within one word:**
      `soffice --headless --convert-to txt:Text --outdir <dir> build/rapport.docx`, then
      `wc -w <dir>/rapport.txt` (gave 5,062 against LibreOffice's 5,063). Earlier counts
      in this log were made the old way and are about 80 too low.
      Cut ~120 words that repeat other sections: the "Seizoen" assumption in 1.3 (4.2
      explains the seasonal effect), the organisational requirements in 2.2 shortened to
      human in command and the owner, the last sentence of 3.2 ("Zo maakt de pijplijn geen
      aannames...") and of 4.5 Uitlegbaarheid ("Zo kan de analist..."), conclusion 6 in
      6.1 without the self-employed caveat (it is in 2.3 and 5.2), and the closing
      paragraph of 6.1 shortened. Exported: **4,943 words** (new method)
- [x] **The .pptx checked against the report** (2026-12-20, the author's request). Still
      right: 425 tests, 1.41, 5 of 19, 0.48 / 1.16, the survey figures, 42 of 65, the 8
      AI incidents (docs/genai_use.md), t/m 2026 Q3, and slide 7's "34% (1–4
      werknemers)" (the data's size class WN_1_5, 1-4 employees; the report's "1 tot 5"
      is CBS's label for the same class). Fixed (the author's choice: fix these and mark
      the deck as old, not rebuild or delete it): slide 2 "niet bruikbaar" -> "niet overal
      bruikbaar"; slide 5 "geheugen voor een herbouw van 3,2 naar 1,65 GB" (a measurement
      of the multi-snapshot silver that was removed) -> "Silver leest alleen de nieuwste
      KVK-upload: 1,5 GB piek, groeit niet mee"; slide 6 "ruim een derde minder" ->
      "ongeveer 40% minder" (as the report); slide 10 "Volgende stap: Azure volgens het
      clouddesign" -> "een pilot van enkele maandelijkse runs, daarna Azure", and its
      notes name the pilot; slide 1 has a line "Eerdere versie (15 minuten, december
      2026). De presentatie van 5 minuten: docs/presentatie.html", and its notes say the
      same. Edited in the slide XML (one text run each, formatting unchanged); rendered
      with LibreOffice and checked: everything fits. Not changed on purpose: the 15-minute
      timing, the Demo slide, and the teacher's feedback topics (they are in the
      scrollytelling page)
- [x] **Presentation, scene 2, first step** (2026-12-21, found by the author): "Het
      KVK-bestand laadt een medewerker" could be read as the file loading the employee.
      Now "Het KVK-bestand wordt ingeladen door een medewerker, met hulp van een lokaal
      taalmodel (Ollama) dat zelf niets mag laden." (the author's wording, with "taalmodel"
      as elsewhere instead of "LLM model"). PDF made again (Playwright in a fresh scratch
      venv; Chromium was still cached); 7 pages, page 3 checked
- [x] **Presentation, closing page** (2026-12-21, the author's request): the line "Live
      demo: het dashboard, de herkomstverkenner en Dagster (python -m tools.demo)" removed;
      the page now ends with "Vragen? / Dank u wel" and the link to the code. PDF made
      again (7 pages). The same day the last speaker note lost "Dank u wel; ik laat graag
      het dashboard live zien." (speaker notes are not in the PDF, so the PDF stays as it is)
- [x] **Report 4.3: "eenheidstests" -> "unittests"** (2026-12-21, the author's
      request: the literal Dutch term is rarely used in practice; one word, Dutch compound
      spelling). Only place in the Dutch documents. Exported again: 4,960 words
      (LibreOffice count), unchanged
- [x] **Report 3.1, canvas row "Veilige infrastructuur"** (2026-12-21, the author's
      question: "alleen bereikbaar vanaf de eigen machine" read as a contradiction with
      moving to the cloud). Not a contradiction (who can reach the services is a setting,
      127.0.0.1; where the code runs is portable, Docker), but the row put both side by
      side without the link. Now "lokaal of in Docker, nu alleen bereikbaar vanaf de eigen
      machine; dezelfde containers kunnen vrijwel ongewijzigd naar Azure (clouddesign,
      5.3)". The other three mentions (2.2 requirements table, the canvas figure, 5.3)
      left as they are. Exported: 4,970 words (LibreOffice count); PDF page 6 checked
- [x] **Submission date** on the title page (2026-12-21, the author's request): "22
      december 2026", the day the author uploads to Canvas (written out like the other
      dates in the report). Exported again: 4,970 words; full test run the same day: 425
      passed (the report's "laatste controle, 18 december 2026" in 4.3 stays true)
- [x] **Presentation: illustrations** (2026-12-21, the author's request: the white
      background felt empty; comic-style images about incapacity for work). Option chosen
      by the author out of three (own SVG drawings, images from an image generator, free
      illustration libraries): six inline SVG line drawings, made by Claude, in the page's
      own colours (light and dark mode), hidden from screen readers. Title page: four
      workers (healthcare, construction, hospitality, office; genders not tied to sectors,
      as the report warns about indirect disadvantage). Scene 1: someone ill at home under
      an umbrella (the insurance) with a calendar of sick days; 2: a conveyor belt from
      CBS/KVK through bronze, silver and gold to a dashboard; 3: two comic panels, "zorg
      +41%" and "horeca −40%"; 4: a checklist under a magnifying glass, and a padlock; 5:
      an account manager and an employer shaking hands, "preventie". Work situations
      rather than sick people, and no jokes about illness. Each scene also has a faint
      background tint, and each scene now **opens with a screen of its own** (heading left,
      drawing right) that is a key stop: without it the keys skipped past the heading,
      so the presentation now has 5 more key presses (title, 5 openers, 19 steps, end).
      Not in the PDF (hidden when printing; the PDF made again is unchanged: 7 pages).
      Checked in Chromium, light and dark, every key stop; no errors. The drawings were
      generated by a throwaway script in the scratchpad; to change one, edit its <svg> in
      the page. Changed the same day (the author: the handshake was not needed, but the
      emphasis on prevention was good): scene 5 now shows the employer's building with a
      large "preventie" label and an arrow to the sick-day calendar of scene 1, now with
      two red crosses instead of nine (prevention leads to fewer sick days); no people.
      Checked light and dark; PDF unchanged (drawings are not printed). Changed 2026-12-22 (the author): the umbrella in scene 1's drawing removed
      (it did not fit; the drawing is now someone ill at home with the sick-day calendar,
      its empty top cropped), and the office worker on the title page got visible arms
      holding the laptop (they were drawn behind the body)
- [x] **"terugtoets" -> "backtest"** (2026-12-21, the author: a literal translation;
      Dutch risk management says backtest, and the code and English docs already do).
      Changed everywhere in Dutch text: report (summary, 3.3, 5.1, 6.1), the presentation
      (scene 3), Q&A practice (3x), demo script (1x), and the speaker note of slide 7 in
      the .pptx. Report exported: 4,970 words (unchanged); presentation PDF made again
- [x] **Presentation, scene 2 diagram: "KVK-bestand, mens bevestigt" -> "KVK-bestand,
      *human in the loop*"** (2026-12-21, the author: a literal translation; the English
      term is the established one, also for a Dutch audience, and the report uses it in
      3.4). Fits the Bronnen box (three lines); PDF made again (7 pages)
- [x] **Report checked before submitting** (2026-12-22, the author's request; read-only
      first). Verified: the six feedback points, the counts (19/27/6 requirements, R1-R18,
      264 columns, 425 tests), the figures, CI green (also today's push), the weekly audit
      (passed 2026-12-21), all commits but the initial one with Claude as co-author. Fixed
      at the author's request: the **De Bruijn et al. (2022)** reference, checked against
      Crossref (DOI 10.1016/j.giq.2021.101666): the author order is de Bruijn, **Warnier,
      Janssen** (the report had Janssen before Warnier, also in the citation in 3.3), the
      title has no "in government", and volume 39(2), article 101666 and the DOI were
      added. Exported: 4,971 words. Not changed (offered, optional): the test date in 4.3
      (18 -> 22 December), "geen geheimen in de code" next to the default database
      password, Reis & Housley not cited in the text, "testen" in 5.4, "de lakehouse" in
      3.4, the README sentence under "Onderhoud: kosten"
- [ ] Submit through **Canvas** (not only the GitHub link): report (Word/PDF) and the
      presentation in a format he can open
      (planned by the author for 2026-12-22)

## First real run (done 2026-10-05)

Done on this machine, one layer at a time, using
`python -m tools.inspect_lakehouse` after each step for an overview (rows, periods, latest
ingest, problems).

### Bronze CBS (done 2026-10-05)
- [x] `python -m pipeline.bronze.cbs --dry-run`: check the periods found per dataset (2020 onward)
      86009NED 2020–2025 (JJ), 80072NED 2020KW01–2026KW02, 83130NED 2020–2023 (JJ),
      81644NED 2020–2026 (JJ), 81589NED 2020KW01–2026KW03. 83130NED ends at 2023
      because CBS marks it as discontinued (`Frequency = Stopgezet`, last modified
      2024-04-17); 86009NED is its successor.
- [x] `python -m pipeline.bronze.cbs`: full first load; note how long it takes and the disk used
      92 requests, 0 failures, 39 s, 6.6 MB on disk, ~240 MB peak memory.
- [x] `python -m tools.inspect_lakehouse --layer bronze`: every configured endpoint has a table, no
      failures in the log (28 tables incl. `_ingestion_log`, no problems)
- [x] Run `pipeline/bronze/cbs.py` a second time: it should make no data requests
      fetched=0, skipped=92 (only the 5 small `Perioden` planning requests are sent)
- [x] Check 81644NED (sector × region): row count, and whether paging was needed
      1,540 rows per year (22 sectors × 70 regions), 10,780 in total; size classes and
      legal forms are measures, not dimensions. No request needed more than one page
      (largest was 1,540 rows), so the paging code is still untested on real data.
      Note: 81644NED counts establishments (vestigingen), not companies.
- [x] Check that every period in `Perioden` has a `Status` value
      All do. Not final yet: 80072NED 2026KW01–02 (Voorlopig); 81644NED 2025–2026
      (Voorlopig); 81589NED 2025KW01–04 (NaderVoorlopig), 2026KW01–03 (Voorlopig).

### Bronze KVK (done 2026-10-05)
- [x] Load one real file with the agent (`python -m pipeline.bronze.kvk_agent`)
      Ollama 0.35.1 (CPU only) with `qwen2.5:7b`; verify + confirm + ingest took 3.8 min,
      ~470 MB peak memory. Batch `kvk_20261005T153745Z_52785a6f`.
- [x] Note the real CSV header; update `REQUIRED_COLUMNS` if needed
      `"Datum aanvang";"Actief";"Insolventie";"Rechtsvorm";"Postcode regio";`
      `"SBI activiteiten";"Hoofdactiviteiten";"Lidstaat"` (quoted, `;`, UTF-8, CRLF).
      Required columns matched as they were; the SBI columns were not recognised, so
      `OPTIONAL_COLUMNS` now has `sbi` = "SBI activiteiten" and `main_activity` =
      "Hoofdactiviteiten" (test: `tests/test_kvk_logic.py`).
- [x] Answer: one row per company, or one row per company per activity?
      One row per company. "SBI activiteiten" is a comma-separated list (1–6+ codes,
      73% have one); "Hoofdactiviteiten" is usually one code (99.4%) but can be several,
      and is always part of the SBI list. Codes are 4, 5 or 6 digits.
- [x] Note the file size and row count (input for the retention policy)
      Zip 12.9 MB, CSV 96.7 MB, 1,921,911 rows; 22 MB per snapshot in bronze Delta.
      File dated 2026-10-01 inside the zip.
- Data notes for silver KVK: only BV (1,916,604) and NV (5,307); Actief J 1,277,560 /
  N 644,351; Insolventie empty, FAIL (77,284) or SURS (14); Lidstaat always NL;
  174,286 rows (9.1%) have an empty postcode region (mostly inactive, nearly all with
  no SBI code) -> the verification warning is expected; 167,002 rows have no SBI code;
  5 start dates don't parse, range 1806–2026; 381,513 rows are exact duplicates of
  another row, which is expected without a company ID (don't deduplicate).

### Silver CBS (done 2026-10-05)
- [x] `python -m pipeline.silver.cbs --preview`: row counts per table, and any warnings about
      keys missing from the code lists (no warnings)
- [x] `python -m pipeline.silver.cbs`, then `python -m tools.inspect_lakehouse --layer silver`: all ten tables
      present, no unknown keys. 3.7 s, ~590 MB peak memory, 1.6 MB on disk; largest is
      `fct_business_count` (521,937 rows). No problems reported.
- [x] Spot-check against CBS StatLine: the national absence percentage for the latest
      quarter, and one sector's figure
      2026KW02 (provisional): national 5.4%, C Industrie 6.2%, both equal to the CBS
      table page for 80072NED; also 2025KW02 5.2%, 2025KW04 5.6%, 2024KW04 5.4% match
      CBS. All 39 rows of 2026KW02 and 2020KW01 equal a fresh API request.
      (The OData v4 API at datasets.cbs.nl returned 404, so it couldn't be used.)
- [x] Check the types after reading back: dates, whole-number counts, UTC timestamps
      Delta schema is right: `date32` dates, `int64` counts/bounds/year/quarter,
      `timestamp[us, UTC]`. Note: plain `DeltaTable.to_pandas()` turns int columns with
      nulls into float64 (`count` has 1,586 nulls, `quarter`/`month` are null for
      other period types). Gold and the dashboard should read with nullable types,
      e.g. `to_pandas(types_mapper=pd.ArrowDtype)`.

### Afterwards
- [x] Fix what the run uncovered, and add a test for each fix (only fix: the KVK SBI
      column names, tested in `tests/test_kvk_logic.py`)
- [x] Turn the checks above into the Delta tests (section 7: `tests/test_delta.py`)
- [x] Later: the same checks as Dagster asset checks (section 5, `checks/layers.py`)

## Assignment (Data and AI Engineering, deadline 2027-01-04)

Checked against the slides (pages 10–18) on 2026-10-15. Strong already: ETL pipeline and
automation, performance work, tests (≥1 required; 359), pipeline steps (≥3 required; all
six covered: ingestion, transformation, serving, model design/testing of the data models,
model integration CBS+KVK and the LLM intake agent, deployment & monitoring), technical
documentation, AI-driven automation (KVK agent).

- [x] Proposal submitted and approved by the teacher
- [x] Code on GitHub (2026-10-15): <https://github.com/stefancodecommit/AOV_Lakehouse>,
      public; the first CI run passed (section 7). Commits show the author's email
- [x] **Insurer framing** (2026-10-15; business value 25%; criteria 1, 3, 7): docs/PROJECT.md
      "The organisation and its need" (need: own benchmarks use privacy-sensitive data, so
      CBS as the privacy-free second-best; users: data analyst finds risks per SBI ->
      manager -> risk management and account managers; business goals,
      scope and boundaries: public aggregated data only, people decide, figures describe
      employees not the self-employed, correlation not cause); README intro. Users: underwriters/actuaries
      (premium differentiation per sector and size), risk management (portfolio early
      warning), account managers (prevention advice to employer clients), sales/product
      (market size)
- [x] **Gold for the insurer** (built 2026-10-15; technical 40%; criterion 5 "quantitative models"):
      self-employed per sector from CBS 81589NED `NatuurlijkePersonen_12` (KVK's open
      data has only BV/NV, no sole traders); an explainable risk index per sector and
      size class (relative to the national figure, with an uncertainty band and a
      trend), a white-box model as on slide 48; tests that validate it.
      Done: `gold_risk_index` + `gold_risk_index_history` (defaults: window 8 quarters,
      trend ±0.05 per year, both self-employed measures, sectors and size classes),
      dashboard page "Risk index", lineage, 7 tests (known answers; season removed;
      final basis; content of the page). Real data 2026 Q2: 5 of 19 sections above
      national (healthcare 1.40), size 1–9 at 0.48 and 100+ at 1.16; only section S
      (Overige dienstverlening) rising (+0.06 per year), still below national
- [x] **Requirements** (2026-10-17; criterion 3; report chapter "Eisenpakket"):
      [docs/requirements.md](docs/requirements.md), in English: stakeholders (suppliers,
      developers, users, DPO), 7 use cases, 19 functional and 27 non-functional
      requirements with MoSCoW priority, status and the test or measurement that verifies
      each (50 tests cited, all checked to exist), 6 organisational requirements, 9
      conditions for use. Open: FR-19 alerts (Could); partly met: NFR-15 default
      Postgres password (Should). NFR-13 met since 2026-10-17: every Must is met
- [x] **README per phase** (2026-10-17; slide 22): pipeline/bronze (1 ingestion),
      pipeline/silver (2 transformation, 5 model integration), pipeline/gold (3 serving,
      4 the risk model), dashboard (3), orchestration (6 deployment & monitoring), tests
      (testing); each with design decisions, how to run, and a proof of working (test
      command + expected result). Phase map in the README. Closes NFR-23
- [x] **Cloud design, Azure** (2026-10-17; learning objective 3):
      [docs/cloud_design.md](docs/cloud_design.md), design only, nothing built: three
      options weighed (chosen: the existing containers on Azure Container Apps with
      Azure Storage and PostgreSQL; rejected for now: Data Factory + Databricks/Fabric,
      and Functions), architecture diagram, component mapping, storage in two steps
      (Azure Files without code change, then ADLS Gen2), security per CIAA (Entra ID,
      managed identities, Key Vault, private endpoints), monitoring and alerts, CI/CD
      with OIDC and Bicep, indicative costs (~€50–200/month), migration path, risks.
      Would close FR-19 and NFR-15 when built
- [x] **GDPR and risks** (2026-10-17; learning objective 6, criterion 7):
      [docs/privacy_and_risks.md](docs/privacy_and_risks.md): data inventory checked on the
      real lakehouse (no personal data about insured persons; minimal personal data of
      employees: `confirmed_by` in the KVK upload log; 851,804 of 1.92M KVK companies
      unique on postcode region + SBI code + start date, so row-level KVK stays
      internal), GDPR principles, DPIA needed only before linking claims data, other
      rules (KVK terms, CC BY, EU AI Act, equal treatment in pricing), risk register
      R1–R18 with measures, actions. New open actions from it: backup of lakehouse/ and
      inbox/kvk/ (R14), vulnerability scanning in CI (R13), retention for the KVK upload
      log and Dagster history (R10); all three done 2026-10-17 (section 5, "Backup, log
      retention, vulnerability scanning")
- [x] **GenAI section** (2026-10-17; slide 15, required): [docs/genai_use.md](docs/genai_use.md),
      in English (the report summarises it in Dutch): tools, why, the way of working,
      the decisions and ideas that came from the author (from the session record), how
      results were checked, advantages, risks with 7 real incidents and how each was
      caught, general risks (understanding, confidentiality: no insurer data shared,
      reliability, over-reliance, licensing). Every commit except GitHub's placeholder credits Claude
- [x] **Author's own reflection** (2026-11-05): in the report, section 5.4 (learning
      to build an AI agent and to use Docker and Docker Compose; the project's size
      and speed; feeling more a manager than a coder, checking the work; use at work;
      next time GitHub Spec Kit). Not repeated in docs/genai_use.md (author's choice)
- [x] **Review by a second AI assistant** (2026-10-26, asked by the author), all points
      handled: (1) **backtest** of the risk index (`tools/backtest_risk.py`, gold's
      README): *higher*/*lower* held a year later in 440 of 440 cases; the trend doesn't
      predict (rising 44% vs stable 45%; correlation +0.12, noise gives a negative one);
      report, dashboard, demo and slides now say "a trend is no forecast"; (2) "band"
      described as **stability** everywhere (dashboard, READMEs); a t-test on the slope
      considered, not added (would change 1 verdict; the trend is descriptive anyway);
      (3) **latent join bug**: business counts were joined on SBI code (aggregates have
      none; 56102 has two sector keys), now on the sector key, with a test that fails on
      the old code; real risk index identical; (4) **"Start here (for the teacher)"** in
      the README; word count checked in the Word export: 4,739 for the whole document,
      so ~285 words of room for the reflection (replacing the placeholder); (5)
      **Q&A practice** in docs/qa_practice.md (18 questions, Dutch answers)
- [ ] **Report** ≤5000 words in the structure of slide 17, with an **executive
      summary** (slide 16) and the canvas (slide 20). **In Dutch** (decided
      2026-10-15); everything else (code, comments, documentation, dashboard) stays in
      English
- [x] **Presentation with demo**, prepared (2026-10-17): docs/presentatie.pptx (Dutch, 10
      slides, ~15 min, slides 5 and 8 can be dropped for a 10-minute slot; speaker notes
      with timing; native chart of the relative risk per section) and docs/demo.md (five
      steps with Dutch talking points, preparation, fallbacks). Still for the author:
      rehearse, make the fallback screenshots the day before. (The Dagster menu labels were
      checked 2026-11-09: the asset graph is under "Lineage", the schedules under
      "Automation".)
- [x] **Demo with one command** (2026-11-09): `python -m tools.demo` starts the dashboard,
      the lakehouse viewer and Dagster, waits until they answer, and opens a start page
      (build/demo_start.html) with five numbered cards and a button per place to show;
      a dot per service. The dashboard's risk page takes `?group=Q`, the viewer
      `?layer=&table=&view=`. Ctrl+C (or a stop signal) stops all three. Checked: real
      run and clean stop, the Dagster links by screenshot; tests/test_demo.py.
      Original item: dashboard, Dagster, lineage explorer,
      lakehouse viewer
- [x] **OpenMetadata for the lineage? Not adopted** (2026-11-27, the author's question and
      decision). The question was whether OpenMetadata
      ([data quality as code](https://docs.open-metadata.org/v2.0.x/how-to-guides/data-quality-observability/quality/data-quality-as-code))
      could build the lineage instead of `tools/lineage.py`. It can't work it out by
      itself: OpenMetadata infers lineage only from SQL (query logs, or SQL given to
      `add_lineage_by_query`), and this pipeline transforms in Python on Delta tables, so
      the lineage would still have to be pushed from `tools/lineage.py` through its lineage
      API. It also needs a server, a database and Elasticsearch/OpenSearch, which is too
      much for a project that runs on one machine. Kept the original design (declared
      lineage, guarded by `tests/test_lineage.py`); added a "Not decided: a data catalog
      such as OpenMetadata" paragraph at the end of section 11 of
      [docs/cloud_design.md](docs/cloud_design.md) (commit f0cbbab)

## 0. Foundations
- [x] Decide the dashboard's audience: personal use, for an educational project
      (2026-10-05). Runs on this machine; no login or public hosting needed.
      Update 2026-10-15: framed for an income-protection insurer (the assignment's
      organisation); still runs locally as a prototype
- [x] `config.yaml` + `pipeline/common/config.py` (2026-10-05): paths, CBS base URL/tables/metadata/start
      year/period preference/pause, KVK URLs/columns/malformed limit, SBI crosswalk URL,
      Ollama host and model. Overrides: `config.local.yaml`, then environment variables
      `LAKEHOUSE__<SECTION>__<KEY>`; unknown keys are an error (`tests/test_config.py`)
- [x] Replace the hard-coded settings in `pipeline/bronze/cbs.py`, `pipeline/silver/cbs.py`,
      `pipeline/bronze/kvk_agent.py`, `pipeline/bronze/reference.py` and `tools/inspect_lakehouse.py`; paths are
      now relative to the project folder, so the scripts work from any directory
- [x] Add retention, Dagster schedules and alert targets to `config.yaml` when those
      parts are built: `quarantine.retention_days`, `delta.vacuum_retention_hours`,
      `kvk.max_snapshot_age_days`, `schedules` (2026-10-08); no alert targets (alerts are
      shown in the Dagster UI)

## 1. Bronze

### CBS: structured bronze, raw_json kept (done 2026-10-08)
Bronze held each CBS record only as JSON text, so it couldn't be queried without parsing.
Now every CBS bronze table also has one column per field, values as received (padding
kept; stripping and renaming stay in silver).
- [x] Field types from the table's DataProperties (dimensions text, measures by Datatype),
      otherwise inferred; nested values as JSON text; a field named like a lineage column
      becomes `field_<name>`
- [x] A later batch can't change a column's type; a field CBS adds becomes a new column
- [x] `python -m pipeline.bronze.cbs --rebuild-columns`: field columns from `raw_json`, no API calls; run
      on the real lakehouse (32 tables). Removed 2026-11-11 with silver's `raw_json`
      fallback: every bronze table has its field columns now
- [x] Silver reads the columns; all 11 silver tables verified identical to before the
      change on the real data
- [x] Lineage, docs/lineage.*, bronze_to_silver.md, README and PROJECT updated

### CBS: data checks before ingestion (done 2026-10-05)
A validation step between `fetch_all` and `write_bronze`; a request that fails is not
written and not logged, so it's retried next run. The expected structure comes from the
table's DataProperties, fetched live once per table per run, only when there is new data.
- [x] Every record has the table's dimension columns and the measures from DataProperties
- [x] The `Perioden` value in every record equals the period that was requested
- [x] Measures are numeric or null (for measures whose Datatype is numeric)
- [x] At least one record for a period that CBS lists as published (code lists too)
- [x] Extra: no two records with the same dimension keys
- [x] Put the checks in `checks/` (`checks/cbs.py`) so ingestion, pytest and Dagster
      asset checks reuse them
- Ran on all 92 batches already in bronze: all pass (no false alarms). A forced
  re-fetch of 80072NED with live checks: 26 of 26 passed.

### CBS: source lifecycle and scope (done 2026-10-05)
- [x] Ingest each table's `TableInfos`; warn when CBS marks a table as stopped or it
      hasn't been modified for longer than its normal interval. Every run fetches it (5
      small requests); a snapshot is stored in `bronze/<table>_tableinfos` only when its
      Modified/MetaDataModified dates change (part of the request key, so bronze keeps a
      history). Warnings never block ingestion (`check_table_lifecycle`, severity
      warning); `tools/inspect_lakehouse.py` shows them separately from problems. Real run:
      83130NED warned as stopped (OutputStatus Gediscontinueerd); others regular
- [x] Cleanup step for scope changes: `python -m pipeline.bronze.cbs --cleanup-scope [--dry-run]`
      removes tables no longer configured (with their log entries) and periods outside
      the start year / period preference. Periods are judged with the ingestion rule on
      CBS's current period list (the Perioden table in bronze is a one-time snapshot and
      would miss newer periods); periods CBS stopped listing are kept. KVK and reference
      tables are never touched. Tested on a copy of the real lakehouse with start year
      2025: 54 periods removed, the next run fetched nothing again

### Reference: SBI 2008 -> SBI 2025 crosswalk (done 2026-10-05)
The CBS tables used here classify sectors with SBI 2008 (CBS publishes SBI 2025 versions
as separate tables, e.g. 86280NED for the business counts). The KVK file mixes both:
of 2.55M SBI codes, 1.42M exist only in SBI 2025 and 0.50M only in SBI 2008; 224
distinct codes are in neither list (mostly 6-digit KVK sub-codes such as 011301).
Source: CBS "schakelschema SBI 2008 - SBI 2025" v2.0
(https://www.cbs.nl/-/media/cbs/onze-diensten/methoden/classificaties/documents/2026/schakelschema-sbi2008sbi2025-v20.xlsx).
- [x] `pipeline/bronze/reference.py`: download (or `--file`), check, load into
      `lakehouse/bronze/reference/sbi2008_sbi2025` with a batch log
- [x] No double loads: the file's SHA-256 is logged and the same file is skipped
      (whatever its name); one Delta commit per file; rows of a batch that was written
      but never logged are removed before the next write; a new CBS version is a new batch
- [x] Checks: expected sheet and columns, codes 4-6 digits, no lost leading zeros, no
      duplicate (SBI 2008, SBI 2025) pairs. v2.0: 1,564 rows, 934 SBI 2008 and 907
      SBI 2025 codes, many-to-many (218 codes split, 277 merge). Warning (CBS quirk): in
      5 rows the SBI 2025 2-digit column was copied from the SBI 2008 side (71111 / 74)
- [x] Silver `map_sbi2008_sbi2025` from the latest batch only (see Silver CBS)
- [x] Decide how silver KVK handles SBI 2025 main codes that came from several SBI 2008
      codes: flags, derived columns only when unambiguous (see Silver KVK below)

### Quarantine (done 2026-10-05)
- [x] Batches that fail a runtime check go to `lakehouse/quarantine/<source>/<timestamp>_<name>/`
      with `report.json` and `records.json`; not logged as ingested (`checks/quarantine.py`)
- [x] The same content (SHA-256) is quarantined once per source and name, so a source that
      keeps failing doesn't add a copy on every run
- [x] KVK: rejected files are copied to quarantine with their verification report (not
      when the file was rejected only because it is already in bronze)
- [x] Reference files (SBI crosswalk) that fail their checks are quarantined the same way
- [x] `tools/inspect_lakehouse.py` lists quarantined batches and counts them as problems
- [x] Monthly quarantine cleanup (decided 2026-10-05): `python -m tools.maintenance quarantine
      [--dry-run]` removes entries that are resolved (same CBS table/entity/period, or a
      newer KVK/reference batch, ingested after the entry) and entries older than
      `quarantine.retention_days` (90). A problem that persists is quarantined again by
      the next run. Tested on real data: a corrupted 2026KW02 batch was kept while
      unresolved and removed after the correct data was ingested
- [x] Schedule it monthly in Dagster (section 5, maintenance job)

### KVK
- [x] Load the first real file and confirm the CSV header (see "Bronze KVK" above)
- [x] One row per company, with SBI codes as comma-separated lists (see above)
- [x] Move the verification checks into `checks/kvk.py` so the agent and Dagster both use
      them (2026-10-05); the report on the real file is identical before and after
- [x] Read uploads from `inbox/kvk/` (2026-10-05): agent tool `list_inbox` (newest first,
      marks files already ingested, says what to do next), bare file names are looked up
      in the inbox, `python -m pipeline.bronze.kvk_agent --inbox` loads the newest new file
      without the LLM. Checked with Ollama on the real inbox

## 2. Silver

### CBS
- [x] Dimensions, facts and mapping table (`pipeline/silver/cbs.py`)
- [x] Removed 81644NED (2026-11-13, from the code review): establishments per sector and
      region were loaded "for a later regional analysis", but no gold table, dashboard
      page or backtest used them. Gone: its 5 endpoints, `fct_establishment_count`,
      `dim_region`. Checked on a copy of the real lakehouse: all 7 gold tables identical;
      `dim_company_size` lost 3 classes only 81644NED had, `dim_period` lost 2026JJ00
- [x] Removed 83130NED (2026-11-13, from the code review): the earlier absence survey
      (2014-2023, stopped by CBS) reached no gold table, and with start_year 2020 it added
      no years 86009NED doesn't have. `source_table` stays, so a successor survey would be
      kept apart. The lifecycle check keeps its tests; 83130NED is now its past example.
      Real data (copy): all 7 gold tables identical
- [x] Fixed 2026-10-05: "942/9420 Werknemersorganisaties" (sectors: trade unions) were
      parsed as size classes because their name contains "werknemer"; size words now
      have to be whole words. Checked over all 1,678 titles: only these two changed
- [x] `map_sbi2008_sbi2025`: crosswalk with division per code (from the code itself),
      `sbi2025_targets`, `sbi2008_sources` and `link_type` (1:1, split, merge,
      many-to-many), `source_version`, `batch_id`
- [x] Write into a staging folder and replace the live tables only when every table
      succeeded; record the `run_id` on every table (2026-10-05). `silver/_staging/<run_id>/`
      is removed after each run; a required table that comes out empty fails the run,
      `map_sbi2008_sbi2025` is optional
- [x] Run log `lakehouse/_run_log` (`pipeline/common/runlog.py`), one row per run: run_id, pipeline,
      start/end, status, error, rows per table, Delta version of every bronze input,
      git commit. Joinable with every silver table on `run_id`
- [x] `tools/inspect_lakehouse.py` shows the latest runs and reports a failed latest run or
      silver tables whose run_id isn't the latest successful one
- [x] Decision (2026-10-05): no SCD type 2 in silver. Silver keeps only current rows (full
      rebuild, 1.6 MB live); SCD2 would make tables larger, need merge logic and force
      every gold query to filter on "current". Disk growth comes from Delta keeping old
      versions after each overwrite (~1.6 MB per run) and is handled by the monthly
      `vacuum`. CBS revision history (provisional -> final) is not tracked; revisit only
      if revisions become an analysis question. KVK can't use SCD2: no company key

### KVK (built 2026-10-05: `pipeline/silver/kvk.py`)
Build one thin table, `lakehouse/silver/kvk_company`, from
`lakehouse/bronze/kvk/basis_bedrijfsgegevens`. Same staging, `run_id` column and run log
as silver CBS (pipeline `silver_kvk`).

Why it's needed:
- Every upload is a full snapshot appended as a new batch, so querying bronze directly
  counts each company once per upload. Silver should own the "which snapshot" rule.
- Bronze stores everything as text (dates, J/N flags, codes).
- KVK SBI codes (up to 6 digits) must be mapped to SBI section and division to join
  with the CBS `dim_sector`.

Planned columns:
- [x] `snapshot_date`, `batch_id`, `is_latest` (from `_batch_id` / `_ingested_at`;
      snapshot_date is the ingest day, the file date isn't in bronze), `source_row_number`
- [x] `start_date` (date) + `has_invalid_start_date`, `is_active` (bool from J/N, null
      otherwise)
- [x] `legal_form`, `insolvency_code`, `postcode_region`, `member_state` (empty -> null)
- [x] `sbi2008_code`, `sbi2008_section`, `sbi2008_division` (joinable with `dim_sector`
      on `sbi_code`; every section/division found in the real data exists there)
- [x] Decision (2026-10-05): a company's sector is its **main activity**
      ("Hoofdactiviteiten"). "SBI activiteiten" (all activities) is not used for the
      sector; keep it in bronze only.
- [x] Decision (2026-10-05): edge cases get a **marker column, not a rule**. Original
      codes stay unchanged; derived columns are filled only where the answer is
      unambiguous, and a flag says why one is missing or uncertain. Gold and the
      dashboard can then filter on the flags.
- [x] Keep the original main code list as it is (`main_activity_codes`), plus
      `main_activity_count`
- [x] Flags for the edge cases found in the 2026-10-01 file:
      - `has_multiple_main_activities`: 11,433 rows (0.6%) list several main codes
      - `has_no_main_activity`: 167,002 rows (nearly all inactive)
      - `is_kvk_subcode`: 6-digit KVK sub-codes such as 620102 (not in either SBI list)
      - `sbi_version`: `2025`, `2008`, `both` (code exists in both lists, so the number
        alone doesn't say which), `unknown`, or `mixed` (several codes of different
        versions). Active companies with one main code:
        942,484 only-2025, 307,732 both, 64 only-2008, 9 unknown; only-2008 codes occur
        almost only on inactive companies (371,900). So KVK has evidently recoded
        active companies to SBI 2025, but `both` stays `both` rather than being assumed
      - `sbi_mapping`: how the code maps to SBI 2008 for joining `dim_sector`
        (`sbi2008`, `1:1`, `merge` = the 2025 code came from several 2008 codes,
        `ambiguous_version`, `unknown_code`, `none`; for several codes the least
        certain one), and `sbi2008_candidates` (number of possible SBI 2008 codes)
- [x] Map SBI 2025 main codes to SBI 2008 with `map_sbi2008_sbi2025` (2025 -> 2008
      direction) for the join with the CBS `dim_sector`; fill the SBI 2008
      section/division only when all source codes share it, else leave it null and
      the flags explain why
- Result on the real file (2026-10-05): 1,277,560 active companies, 90.2% with an SBI
  2008 section and division, 72.1% with a single SBI 2008 code. Section filled per
  mapping: 1:1 100%, ambiguous_version 90%, merge 71%. 12 s, ~1.3 GB peak memory
  (2.3 GB before the memory fix of 2026-10-08)
  (matters for Docker sizing), 23 MB per snapshot in silver
- [x] Decision (2026-10-05): 4-digit KVK codes such as 7111 (SBI 2008 class codes without
      a subclass, not in the crosswalk) stay `unknown_code`; no extra mapping rule

### KVK: incremental updates (done 2026-10-10; replaced 2026-11-11, see below)
Why: KVK is the part that grows. With the latest snapshot plus one per month kept, a full
rebuild every run would need ~1.2 GB more memory per month kept (~23M rows after a year).
- [x] A run compares the successful batches in bronze's `_batch_log` with the batches in
      kvk_company: builds only new snapshots, deletes retired ones, one snapshot per
      commit; `is_latest` moves in one commit (never two latest, never none)
- [x] Full rebuild (newest snapshot first, then the older ones, one at a time) when the
      SBI crosswalk's content changed (fingerprint in the run log), when `LOGIC_VERSION`
      was raised, or with `--full`; `--preview` shows what the next run would do
- [x] A run that stops halfway is finished by the next one: a snapshot from a run that
      didn't succeed is rebuilt. `run_id` is now per snapshot; the layer check is "one
      run per snapshot" (Dagster too); `inspect_lakehouse` flags rows of failed runs
- [x] Partitioned by `batch_id`: the batches present are read from the Delta log (no
      data read), a retired snapshot is dropped as a folder
- [x] Memory, measured on simulated monthly uploads (4 snapshots, 7.7M rows): full
      rebuild 1.65 GB (3.2 GB before the fixes below), adding one 1.8 GB, nothing new
      0.18 GB. Real data: full rebuild 1.46 GB, nothing new 0.7 s. Fixes found by
      measuring: present batches from the Delta log instead of reading two columns of
      every row; one snapshot per write call (the libraries keep memory in proportion
      to everything passed through one call); staging before a partitioned write
      (+400 MB otherwise); Arrow's system allocator and at most 2 glibc arenas, so
      memory is handed back between snapshots (`lean_memory`)
- [x] Tests: the plan (full/incremental/redo), a second upload (only that one is read
      from bronze), nothing new (no new Delta version), a retired batch, a crash before
      the flag moves, a full rebuild stopped after the first snapshot, a crosswalk
      change (same content: nothing; other content: full); each time the table equals
      a full rebuild. Two deliberately broken versions (flag never moves; failed runs
      never redone) each fail tests. Real data: identical to the table of 2026-10-08
- [x] Safety net (found while testing): `monkeypatch.undo()` in a test also undid the
      isolated lakehouse; caught before anything was written, but conftest now checks
      the paths at the end of every test too, and refuses every Delta write to the real
      lakehouse or inbox for the whole test session (proven with a probe test)
- [x] **KVK's own file date** (2026-10-26; was an open question): the CSV has no date
      column and KVK's page states none, but the CSV inside the zip carries KVK's export
      time (real file: 2026-10-01 23:34; loaded 2026-10-05; newest start date
      2026-09-30, consistent). checks/kvk.py reads it (`file_date`; a 1980 zip date or a
      loose CSV: none, with a warning) and warns when a start date is later; the batch
      log stores it (`schema_mode="merge"`); `kvk_agent --backfill-file-dates` filled
      the existing batch from the same file in the inbox (removed 2026-11-11: no batch
      without a file date is left). Silver: `snapshot_date` = file
      date, else the upload day, with `snapshot_date_source` (kvk_file / upload);
      LOGIC_VERSION 3 rebuilt it: only snapshot_date changed (2026-10-05 → 2026-10-01),
      all else identical; gold's median ages moved ≤ 0.1 year. The KVK freshness check
      now measures the data's age (file date). Side find: KVK refreshes the file every
      working day; the server had a newer one (2026-10-23)

### KVK: silver holds only the newest upload (done 2026-11-11)
Why: a code review found that nothing used the snapshot history in silver. Gold read only
the latest snapshot, the open dataset has no company number to link snapshots, and the
real lakehouse had only ever held one snapshot, so the incremental machinery above had
never run on real data.
- [x] Silver builds `kvk_company` from the newest successful batch and publishes it
      through `pipeline/common/publish.py`, like silver CBS. Removed: the sync plan,
      `LOGIC_VERSION`, the crosswalk fingerprint, partitioning, `lean_memory`, `--full`,
      `is_latest`. Bronze still keeps the uploads (newest + first of each month): KVK
      serves only its current file, so the history stays recoverable
- [x] `publish.py` adds `run_id` in place and streams the staged table into the live
      one (silver KVK's 1.9M rows); live tables are written unpartitioned
- [x] Layer checks: "one run_id" and "exactly one snapshot" instead of "one run per
      snapshot" and "latest snapshot present" (Dagster too)
- [x] Real data, on a copy of the lakehouse: kvk_company identical (1,921,911 rows, every
      column except `is_latest`); gold identical; peak memory 1.74 GB (old code 1.62 GB
      for one snapshot)

Notes:
- There is no KVK number or company ID in the open dataset, so individual companies
  can't be tracked across snapshots; compare snapshots only in aggregate.

## 3. Gold (built 2026-10-05: `pipeline/gold/build.py`)
Main question: which company characteristics (sector, size class) go together with
higher sickness absence. See `docs/PROJECT.md` for the sub-questions.
- [x] `gold_absence_by_sector`: absence % per sector (every CBS level, `sbi_level` says
      which; the dashboard defaults to sections) and national total; difference from the
      total in percentage points; rank within the level per quarter; change versus the
      same quarter a year earlier; rolling four-quarter average (only with four
      consecutive quarters). Checked by hand: C Industrie 2026KW02 6.2%, +0.8 pp vs
      national, +0.2 pp vs 2025KW02, rolling 6.3%
- [x] `gold_absence_by_size`: the same comparisons per size class, quarterly absence % from
      80072NED (persons employed) and yearly share of employees absent from 86009NED
      (employees, with 95% bounds), side by side. Real data: absence rises with size
      (2026KW02: 1-9 2.5%, 10-99 4.7%, 100+ 6.2%)
- [x] `gold_absence_profile`: every 86009NED measure per sector and size class with 95%
      interval, national value, `differs_from_national` (interval excludes the national
      value) + `direction`, and `rank_in_topic` (e.g. top causes)
- [x] `gold_business_context`: businesses per sector and size band (81589NED). CBS rounds
      counts to fives, so bands can differ from the total by up to 15
- [x] `gold_kvk_context` (split off from business context: other grain and period):
      active companies and median company age per SBI 2008 section and legal form from
      the latest KVK snapshot; companies without a determined section as "unknown"
- [x] Every gold row carries its period status (`is_provisional`) and `data_as_of`;
      comparisons that mix provisional and final figures are flagged
      (`yoy_mixes_status`, `rolling_4q_has_provisional`); final rows never mix
- [x] Mark groups with fewer than 10 companies (KVK re-identification rule) with
      `is_small_group`; the dashboard hides them by default
- [x] Same staging-and-swap publishing, `run_id` and run log as silver (pipeline `gold`);
      the run log's inputs include the silver run_ids read. Gold refuses to build from
      silver CBS tables of different runs
- [x] Decision (2026-10-05): provisional figures are shown by default, clearly marked
      (`period_status`, `is_provisional`), with a dashboard switch "final figures only".
      Comparisons that mix provisional and final figures are flagged

## 4. Streamlit dashboard (built 2026-10-06: `dashboard/`)
Run: `.venv/bin/streamlit run dashboard/app.py`
- [x] App in `dashboard/` that reads gold tables only
- [x] Cache per gold Delta table version (and folder), so new data shows without a restart
- [x] Check that the gold tables shown come from the same `run_id` (warning per page)
- [x] Pages: Overview, Sectors, Size classes, Behind the numbers, Context
- [x] Filters for period, sector level, sector and size class; seasonally fair
      comparisons (same quarter last year, rolling four-quarter average)
- [x] Show data freshness and provisional/final status on every page; provisional
      points drawn hollow, with a footnote
- [x] Switch "final figures only" (default off, kept across pages), a note when a
      comparison mixes provisional and final figures, and an explanation when nothing
      final is left to show
- [x] Credit CBS and KVK (CC BY 4.0) on every page (sidebar)
- [x] Data dictionary page: columns and types read from the gold tables, survey measures
      from CBS metadata
- [x] Table view on every page; KVK groups under 10 hidden by default
- Checked on real data: every page renders in both switch states (AppTest); charts
  rendered to images and reviewed (diverging bars: colour marks the side only; single
  series without a legend; direct labels on the size lines)
- [x] Limit the dashboard to this machine (done 2026-10-17, requirement NFR-13):
      `.streamlit/config.toml` with `address = "127.0.0.1"`. Proven: before, Streamlit
      listened on `*:8598` and answered on the network address; after, it listens on
      127.0.0.1 and the network address is refused. Docker keeps working: its command
      line `--server.address 0.0.0.0` takes precedence (checked), and the port is
      published on 127.0.0.1 only. Test: `test_dashboard_is_reachable_from_this_machine_only`
      (fails when the address is changed, checked)
- [x] *Behind the numbers* with less text (done 2026-12-11): the page was mostly bullet
      lists (23 bullets for Q in 2025) and a five-line caption. Now, top to bottom:
      - three tiles that answer the page's question: more people absent (share absent),
        longer absences (working days of the latest absence), more work-related (mainly +
        partly caused by work; the sum has no interval, so its verdict comes from the
        two parts and is only higher or lower when both differ the same way)
      - one line: "23 of 39 measures differ; about 2 would by chance alone"
      - a chart of every percentage that differs (`charts.differences`): red above, blue
        below, one panel per topic, because each topic is a share of a different group
      - the latest absence's duration as two 100% bars, the group and national
        (`charts.duration_bars`), with an ordinal blue ramp (four ordered bands; the
        palette has only three categorical colours). Ramp steps from the reference
        palette's ordinal guidance; contrast of the lightest step against the surface
        checked in Python (light 2.0:1, dark 2.5:1), the validator script not run (no
        Node.js)
      - the measure names in English (`MEASURES` in `views/profile.py`); the table keeps
        CBS's Dutch name next to it
      Checked: the page renders for a sector and a size class on real data (AppTest),
      `tests/test_dashboard.py` passes. Not checked: the charts as images (headless
      Firefox gave no screenshot); look at them in the browser
      - [x] Look at the two new charts in light and dark mode (checked by the author in
        the browser, 2026-12-11, after the fix below)
      - Author's review (2026-12-11): the duration chart was too small to read, labels
        overlapping on the legend and the x-axis. Cause: a one-row legend (title + four
        long band names) wider than the chart; Vega's fit takes that width from the plot.
        Fixed with short band names ("1–5 days" … "210+ days"; the caption keeps the
        full ones), no legend title, a taller chart and at most 5 x-ticks.
        *Per topic* removed at the author's request: it repeated the chart of what
        differs and the tiles; every measure with its interval stays in the table
- [x] *Context*: the section "Businesses per sector and size band (CBS)" removed at the
      author's request (2026-12-11): it added little. `gold_business_context` stays in
      gold and in the data dictionary; the businesses per sector (and the share run by
      natural persons) are still in the risk index's tooltip. `charts.stacked_bands`
      went with it (no other page used it); `test_every_table_column_has_a_title_and_an_explanation` no
      longer expects that table on a page

## 5. Orchestration (Dagster) (built 2026-10-06: `orchestration/`)
Run: `DAGSTER_HOME=$PWD/orchestration .venv/bin/dagster dev -f orchestration/definitions.py`
- [x] Assets: cbs_bronze, sbi_crosswalk, kvk_bronze, silver_cbs, silver_kvk, gold
- [x] Decision (2026-10-06): CBS is checked **monthly** (1st, 06:00), not quarterly: CBS
      release dates vary, and a run without new data costs a few small requests
- [x] Bronze CBS (and the crosswalk) only materialise when something new was loaded
      (`skippable`); an empty run stops there
- [x] Silver and gold rebuild only after new upstream data (eager automation condition)
      and only when the upstream blocking checks passed; the dashboard needs no trigger
      (it reads gold by Delta version)
- [x] Bronze KVK started by a person in the UI, with the file name typed as confirmation
      (`ingest_confirmed_file`, deliberately not an agent tool); a new batch triggers
      silver KVK and gold
- [x] Asset checks after each layer (`checks/layers.py`): tables filled, one run_id,
      unique keys, keys present in dimensions; blocking. Checked on real data: all pass
- [x] Freshness checks (`checks/freshness.py`, warnings): CBS quarterly <= 4 months
      behind, yearly <= 15 months (stopped tables skipped), KVK snapshot <= 45 days
      (`kvk.max_snapshot_age_days`); own monthly job, because checks on a skipped asset
      don't run
- [x] Decision (2026-10-06): failures are shown in the Dagster UI; no email/Slack alerts
- [x] Monthly maintenance job (15th, 03:00): quarantine cleanup, KVK retention (latest +
      first snapshot of each month; removed batches marked "retired" in the batch log),
      Delta optimize and vacuum (`delta.vacuum_retention_hours`, 7 days); at most one
      writing run at a time (`orchestration/dagster.yaml`)
- [x] First-time setup job `register_existing_data`: records bronze loaded before Dagster
      as materialized; without it automatic rebuilds never start (found while testing)

### Backup, log retention, vulnerability scanning (done 2026-10-17; risks R14, R10, R13)
- [x] **Backup** (`tools/backup.py`, R14): `lakehouse/` + `inbox/kvk/` as one archive in
      `backups/` (`backup.path`, `backup.keep: 3`), every `_delta_log` archived before
      the data files (so each commit in the archive has its files), a manifest, verified
      after writing by unpacking and opening every table; `restore` only into an empty
      folder. Real data: 162 MB in 13 s, ~70 MB memory; restored and compared: 57 tables,
      same versions and row counts, KVK zip identical. Also from inside the daemon
      container (`./backups` mounted; files owned by the host user)
- [x] **Log retention** (R10): `tools.maintenance personal-data`: `confirmed_by` →
      `removed` after `retention.confirmed_by_days` (365), file paths in
      `verification_report` shortened to the file name (new reports store the name only,
      `checks/kvk.py`); applied to the real log (1 row: path shortened; silver KVK sees
      nothing new). Dagster: runs older than `retention.dagster_runs_days` (180) deleted
      with their log files, except runs holding an asset's latest materialization or a
      check's latest result (otherwise automation would stop); ticks purged after 90 days
      (`dagster.yaml`, both)
- [x] **Maintenance steps in order**: found while adding the backup: the job's ops had
      no dependencies, so Dagster could run them at the same time (e.g. vacuum during
      the KVK retention delete); now chained with `Nothing` inputs, with a test
- [x] **Vulnerability scanning** (R13): `.github/workflows/audit.yml`, `pip-audit
      --strict` on `requirements-dev.txt` and the new `requirements-docker.txt` (the
      Dockerfile's two extra packages moved there), on pin changes and weekly. Locally
      2026-10-17: no known vulnerabilities
- [x] **Backup location** (2026-10-26): this machine has one disk and no synced folder;
      the author chose to keep the backups here for now. Guard added: a backup on the
      lakehouse's disk logs a warning (also in Dagster); with
      `backup.require_other_disk: true` it refuses before writing anything (an unplugged
      USB drive would otherwise get its folder on the internal disk). Test
      `test_a_backup_on_the_lakehouse_disk_warns_or_refuses`
- [x] **Image scan with Trivy** (2026-10-26, R13): job `image-scan` in
      `.github/workflows/audit.yml`: builds the image, fetches Trivy 0.75.0 as a release
      file with its SHA-256 checked (not the GitHub Action: its tags were hijacked in
      March 2026, CVE-2026-33634), fails on CRITICAL/HIGH findings that have a fix; also
      on Dockerfile changes and weekly. First scan found: the base image still ships pip
      25.0.1 (5 medium advisories) and pip carries old copies of certifi, urllib3,
      msgpack (1 critical, 4 high); fixed by upgrading pip to 26.2.1 for the install and
      removing it afterwards (nothing needs it at runtime; image 1.3 → 1.25 GB). Left:
      44 high findings in Debian 13.7 packages without a fix yet (util-linux, ncurses,
      systemd libs, perl): shown in the log, they go when Debian fixes them and the
      image is rebuilt
- [x] **First audit failure** (weekly run 2026-10-26): new advisories for pillow 12.3.0
      (26, fixed in 13.0.0), filelock 4.0.12 (3, fixed in 4.2.1) and certifi 2026.7.22
      (fixed in 2026.10.19). pillow 13 and filelock 4.2.1 need Python 3.11+, and
      streamlit 1.65 requires pillow<13: raised streamlit to 1.66.1, and moved the local
      `.venv` from Python 3.10 (Ubuntu 22.04's) to 3.12 through uv, the same as CI and
      Docker (the old one kept as `.venv-py310` until this is confirmed, then delete it).
      Checked: 383 tests, silver and gold rebuilt on 3.12 identical to the 3.10 build
      (19 tables, values and row counts), report export, backup, `pip-audit` clean.
      Docker image not rebuilt locally (Docker Desktop was off): CI builds it
- [x] **CI warnings** (2026-10-26): "Node.js 20 is deprecated" for `actions/checkout@v4`
      and `actions/setup-python@v5` → both on `@v7` (Node.js 24; the breaking changes in
      v7 don't affect these workflows). "ubuntu-latest will migrate to Ubuntu 26" → the
      runner is pinned to `ubuntu-24.04`, like the package versions
- [x] **Image scan failed** (weekly run 2026-11-09): zlib1g in the Debian 13.7 base image
      had two new HIGH advisories (CVE-2026-85091, heap overflow; CVE-2026-76844) with a
      fix in Debian (`+deb13u1`) that the official `python:3.12-slim` didn't have yet.
      The Dockerfile now applies Debian's security updates at build time (`apt-get
      upgrade`, 1 package upgraded); rebuilt locally: zlib fixed, imports and Dagster
      validation pass, the scan rule passes (no fixable critical/high findings left)
- [x] Moved CI to `ubuntu-26.04` (2026-11-11), after the dev machine went to Ubuntu
      26.04.1: the runner exists, Python 3.12.16 is built for it, Docker 29.4 is on it.
      Checked on the dev machine first (Ubuntu 26.04, a fresh venv as in CI): install
      without conflicts, `ruff check` clean, 402 tests, pip-audit clean. The whole
      project was also checked after the OS upgrade (tests, pipeline previews, live CBS
      test, report export, Docker build and Compose stack, demo, Ollama): all working
- [x] **Audit failure** (weekly run 2026-12-07, pip-audit job; image scan passed):
      30 new advisories for filelock 4.2.1 (an indirect dependency, only in
      constraints.txt), all fixed in 4.3.0 (released 2026-11-22). Raised the pin to
      4.3.0. Checked 2026-12-10: `pip-audit` clean (same command as CI), `pip check`
      no conflicts, `ruff check` clean, 425 tests pass. CI confirmed (push run on
      ae84f16, 2026-12-10): pip-audit and image-scan both passed, tests too
- Real runs (2026-10-06): monthly CBS ingest skipped (nothing new), silver + gold built
  with all 12 checks passing, freshness and maintenance jobs succeeded
- Found while testing: Dagster runs steps in their own process and drops the project
  folder from the import path there, so modules the scripts import late failed
  ("No module named 'publish'"); definitions.py now imports them up front, and a test
  runs the real `dagster` command to catch this

## 6. Deployment (Docker Compose) (built 2026-10-08)
Run: `docker compose up -d` (Dagster http://localhost:3000, dashboard :8501)
- [x] `Dockerfile`: one image (python 3.12, 1.3 GB) for Dagster, the dashboard and the
      agent; `CODE_VERSION` build arg for the run log (no git in the image)
- [x] `docker-compose.yml`: dagster-webserver, dagster-daemon, postgres (Dagster's run
      history; `orchestration/docker/dagster.yaml`), dashboard; ollama, ollama-pull and
      kvk-agent behind the profile `agent` (the model is a 4.7 GB download)
- [x] Volumes: `lakehouse/` and `inbox/` bind-mounted from the project folder (Docker
      and local runs share the data); containers run as the host user, so files stay
      yours; ports on 127.0.0.1 only (answers the open question for Docker)
- [x] Pull the Ollama model on first start (`ollama-pull`), or reuse the host's models
      with `OLLAMA_DIR=~/.ollama`
- [x] Minimum machine documented (README), measured: Docker ~3 GB memory for the
      pipeline, ~8 GB with the chat agent; disk ~1.3 GB image + lakehouse
- [x] README: Docker section (start, stop, first time, agent, minimum machine)
- Tested in Docker (2026-10-08): jobs through the queue (register_existing_data,
  freshness), silver CBS, silver KVK and gold with all checks passing, the automatic
  rebuild of gold after silver KVK, every dashboard page inside its container
- Found while testing, fixed:
  - dagster-postgres needs a driver it doesn't install, and with SQLAlchemy 2.1 queued
    runs failed with an SQL syntax error: the image pins SQLAlchemy 2.0 + psycopg2
  - Docker Desktop here has 3.67 GB: silver KVK (2.3 GB) and gold (1.6 GB) were killed
    for lack of memory. Silver KVK now reads only the columns it needs and keeps
    repeated text as categories (1.3 GB); gold reads only the latest KVK snapshot's
    columns (1.1 GB). Output checked identical; silver KVK rows now in a fixed order
- [x] Docker Desktop's memory raised to 8 GB (2026-10-08; `MemoryMiB` in
      ~/.docker/desktop/settings-store.json, a backup of the old file next to it)
- [x] KVK chat agent tried in Docker (2026-10-08): Ollama in Docker with the model copied
      from ~/.ollama (no download), `docker compose --profile agent run --rm kvk-agent`;
      it read the inbox and lakehouse through the mounts and answered correctly
- Fixed while trying it: `up` also started the interactive kvk-agent in the background
  (now its own profile, started only with `run`); mounting ~/.ollama was dropped as an
  option (Ollama runs as root and could leave root-owned files in the home folder) in
  favour of copying the model into the Docker volume

## Folder structure (reorganised 2026-10-08)
- [x] The root had 14 scripts side by side; now `pipeline/` (bronze/, silver/, gold/,
      common/) holds the data flow and `tools/` what is run by hand; PROJECT.md moved to
      `docs/`. Scripts run as modules: `python -m pipeline.bronze.cbs`. Checked: all tests,
      every entry point on the real lakehouse (read-only modes), the Docker image (imports,
      Dagster definitions, the KVK agent) and `docker compose config`

## Lakehouse viewer (built 2026-10-08: `tools/lakehouse_viewer.py`)
- [x] Browse every Delta table (bronze, silver, gold, run log), any version, read-only;
      text filter over the whole table
- [x] Data quality view: completeness, blank and padded text, distinct values, min/max,
      most common value per column; flag true counts; duplicate rows; duplicate keys
      (keys from `checks/layers.py`). Real data: 381,513 duplicate rows in bronze KVK (as
      known), 0 duplicate keys everywhere, no padded text in silver or gold
- [x] `CategoryGroupID` in `81644ned_regios` is text (every value is empty, so bronze
      inferred text) while it is a number in other code lists. **Decided 2026-10-26: keep
      text.** Arrow's null type works in delta-rs but becomes Delta's `void`, which isn't
      in the Delta protocol (Spark/Fabric may refuse the table; the cloud design reads
      Delta with other engines). Nothing reads the column (silver uses CategoryGroupID
      only for the sector and size lists), raw_json keeps the original, and a later
      number still fits (stored as text). Recorded in bronze's README, pinned by a test
      (`test_an_all_empty_field_is_text_and_a_later_number_still_fits`)

## Documentation
- [x] `docs/bronze_to_silver.md`: how each silver table is made, with real examples
      (2026-10-08)
- [x] Column lineage bronze -> silver (2026-10-08): `tools/lineage.py` is the source; it
      generates `docs/lineage.md` (`python -m tools.lineage`) and the column lineage of the
      Dagster assets silver_cbs and silver_kvk. Correction (2026-10-08): the free Dagster
      UI doesn't draw column lineage (a Dagster+ feature); it does show the column list,
      so each column's description there starts with "From <bronze field>".
- [x] Lineage diagrams (2026-10-08), generated by `python -m tools.lineage` as Mermaid: an
      overview (sources -> silver tables) and one diagram per silver table (bronze fields
      -> columns), in `docs/lineage.md` (GitHub draws them) and `docs/lineage.html` (one
      page for a browser; loads Mermaid from the internet). Checked by rendering the page.
      (`docs/lineage.html` removed 2026-11-13, see section "Code review")
- [x] Interactive lineage explorer (2026-10-08): `docs/lineage_explorer.html`, generated
      by `python -m tools.lineage` from `tools/lineage_explorer_template.html`; pick a silver column
      (its whole chain back to bronze) or a bronze field (everything that depends on it),
      click boxes to follow the path; the address keeps the selection (#table.column);
      works offline. Checked by rendering both directions `tests/test_lineage.py` fails when a
      silver column has no entry, a named bronze field doesn't exist, or the document
      is out of date. 133 columns in 12 tables
- [x] Column lineage silver -> gold (2026-10-08): `GOLD_LINEAGE` in `tools/lineage.py`; every
      gold column names the silver column(s) it is made from (comparisons such as
      diff_from_national_pp name the value they compare). docs/lineage.* and the explorer
      show bronze -> silver -> gold (the explorer now opens on a gold column); the Dagster
      gold asset lists its columns with their origin; tests check that every gold column
      is documented, in order, and reads only silver
- [x] Data model diagrams (ERD) in README.md (2026-11-19), section "The data model": silver
      as a star schema (keys, foreign keys, main value per table; 16 relationships) and
      gold's 7 tables with their grain (no joins, on purpose). Drawn by hand in Mermaid;
      every relationship first checked on the real lakehouse (0 orphans; empty sector or
      size keys are by design, `member_type`). `tests/test_readme_erd.py` (4 tests) fails
      when a diagram names a table, column or key that doesn't exist, checked by breaking
      the diagram three ways. 394 tests.
- [x] **checks/README.md** (2026-12-03, asked by the author: every main folder had a
      README except `checks/`). One page for all data checks, which were described in
      pieces (bronze README, orchestration README, PROJECT.md, docstrings): the three
      moments (before writing to bronze, after a layer is published, monthly
      freshness), errors vs. warnings, a table per file (what, when, severity, run by),
      the two freshness rules, quarantine and its cleanup, design decisions, and
      `tests/test_checks.py` (39 tests) as proof. Every claim checked against the code;
      one corrected while writing: a failing *gold* check does not protect the
      dashboard (it reads gold as it is), it only shows in the Dagster UI. Linked from
      the bronze and orchestration READMEs and the root README's folder overview.
      No README proposed for `tools/` and `pipeline/common/`: INSTRUCTIONS.md and the
      docstrings already cover them (the author asked only for `checks/`)
- [x] **How a test run works, and how a setting reaches the code** (2026-12-04, at the
      author's request: "this makes it easier for a reviewer to understand").
      tests/README.md: a new section "How a test run works" (pytest builds the list from
      `tests/` by name, keeps what the command line selects, runs each test with the
      fixtures of conftest.py; parametrized tests are several entries; what starts a
      run: by hand or GitHub Actions on every push, Ubuntu and Windows, not on a local
      commit), and "Run part of it" as a table of commands and what runs, with
      `--collect-only` to see the list. Counts left out on purpose: they change with
      every test (the totals stay where `test_doc_numbers.py` checks them). README.md,
      "Configuration": the order config.yaml < config.local.yaml < LAKEHOUSE__ variables,
      one `settings` dictionary, misspelled names refused, and folders looked up at run
      time through `pipeline/common/paths.py` (why the tests need only three settings).
      How a pipeline run is started stays in INSTRUCTIONS.md (sections 2, 3 and 5)

## Known issues
- [x] deltalake aborts at interpreter exit ("terminate called without an active
      exception", exit code 134) in some runs after reading a Delta table; seen with
      deltalake 1.4.2, 1.5.1 and 1.6.6. Cause found 2026-10-08: a timing race, a
      background thread of the library is still busy for a moment after a read; scripts
      that exit right after a read crash (9-14 of 20 runs), scripts that do more work
      afterwards rarely do. Mitigated: pipeline/common/config.py (imported by every script) pauses 0.1 s
      at exit; measured 0 of 30 with even 0.02 s. Test: tests/test_config.py

## 7. Tests and CI

`tests/test_bronze_logic.py` and `tests/test_silver_logic.py` cover the pure logic;
`tests/test_kvk_logic.py` the KVK file verification; `tests/test_reference.py` the SBI
crosswalk; `tests/test_checks.py` the CBS and KVK checks and quarantine;
`tests/test_maintenance.py` the maintenance tasks; `tests/test_backup.py` backup and restore; `tests/test_config.py` the
configuration; `tests/test_kvk_silver.py` silver KVK; `tests/test_gold.py` gold;
`tests/test_dashboard.py` the dashboard (every page headless); `tests/test_orchestration.py`
Dagster; `tests/test_delta.py` writes real Delta tables in `tmp_path` (380 tests, ~85 s). `conftest.py` fails a test when any module still points at the real
lakehouse or inbox. Checked by breaking the code on purpose:
removing the delete-before-write, an empty `done_keys()` and non-UTC silver timestamps
each make the right tests fail.

Delta tests (done 2026-10-05, `tests/test_delta.py`):
- [x] Bronze: a revised period replaces its rows (no duplicates) after `write_bronze`;
      also a repeated write (crash before the log) and a non-split request
- [x] Bronze: `done_keys()` reads back what `log_success()` wrote
- [x] Bronze: `run()` with fake HTTP but real Delta: second run makes no data
      requests; a status change refetches only that period and replaces its rows
- [x] Silver: `pipeline/silver/cbs.py` end to end from real bronze Delta tables; values equal
      the in-memory build; types read back (date32, int64 counts, bool, UTC timestamps);
      a rerun replaces the tables
- [x] Optional live test, marked `@pytest.mark.live` and skipped by default (also in
      `pytest.ini`): fetches `81589NED/Perioden`. Run with `pytest -m live`

Later, as each part is built:
- [x] Tests for the data checks, quarantine, scope cleanup, silver KVK, gold, the
      dashboard's data loading and the Dagster definitions (all built with their parts)
- [x] GitHub Actions stage 1: run pytest on every push (`.github/workflows/tests.yml`).
      **Ran on GitHub 2026-10-15** (first push to stefancodecommit/AOV_Lakehouse, commit
      aa04b82): Python 3.12, pinned versions, all tests passed (job `pytest`, 1 min 38 s).
      Before that, run locally the way
      CI would (2026-10-08): a clean `python:3.12` container with only the committed
      files, `pip install -r requirements-dev.txt`, `pytest -m "not live"`. The first
      try failed (79 tests): a fresh install got **pandas 3.0.6** (`pandas>=2.0`), which
      the code doesn't support yet. Fixed by pinning exact versions (requirements.txt,
      constraints.txt); then all 348 tests pass on Python 3.12
- [x] GitHub Actions stage 3: build the Docker image after the tests pass, and check the
      code and the Dagster definitions load in it. **Ran on GitHub 2026-10-15**: image
      built, imports and `dagster definitions validate` passed (job `docker-build`, 47 s).
      Before that, run locally
      2026-10-08 with the pinned versions: image builds, imports and
      `dagster definitions validate` pass
- [x] Exact package versions (2026-10-08): requirements.txt pins the packages the project
      uses, constraints.txt every package they pull in; the Dockerfile installs the
      same. The Docker image had pandas 3.0.6 and still the code from before the
      reorganisation; rebuilt (`docker compose build`): new layout, pandas 2.3.3

- [x] **Linter** (2026-11-09): Ruff 0.17.2 (pinned in requirements-dev.txt, settings
      in pyproject.toml): Ruff's defaults (errors, undefined/unused names), bug patterns
      (B) and import order (I); B905 (zip strict) left out on purpose. First run: no
      real bugs; fixed 4 unused imports, 1 unused variable (kvk_agent), import order in
      26 files, `raise SystemExit(1) from None` (3), and in the tests a shadowed import,
      two mutable-default counters, two lambdas, mid-file imports. GitHub Actions runs
      `ruff check .` before the tests. Checked: 402 tests, Dagster validate, lineage
      docs unchanged, every module imports

- [x] **Context on hover** (2026-11-11, dashboard layout unchanged): tooltips say what a
      value means ("How to read" per chart; risk index: stability band, trend "no
      forecast", absence vs national, provisional quarters, businesses; survey charts: inside or outside the margin
      of error; bars: the national value next to the difference). Table columns: readable
      titles and, on hover, the column lineage's description (one source). Help added on
      *Falling* and sharpened on *Rising*, *Highest/Lowest sector*. The lineage text of
      `trend` now says "no forecast". Tests: every table column on every page has an
      explanation (fails when one is missing), and the tooltips carry the meaning

- [x] **Windows** (2026-12-03, asked by the author: the instructions were for Linux and
      macOS only). Done in four parts:
      1. INSTRUCTIONS.md, new section "On Windows" (end of section 1): setup in
         PowerShell (`py -3.12 -m venv .venv`, `.venv\Scripts\Activate.ps1`), the rule
         "leave out `.venv/bin/`" instead of repeating every command, and a table of the
         commands written differently (DAGSTER_HOME, curl.exe, start, Move-Item,
         robocopy for `cp -n`, Ollama); short paths because of the 260-character limit;
         Docker Desktop as the simplest way. The intro and the Python line point to it
      2. README "Quick start": Linux, macOS or Windows, with the rule and a link
      3. `tools/demo.py` crashed on Windows (`signal.SIGHUP` and `os.killpg` don't exist
         there): a new process group through `CREATE_NEW_PROCESS_GROUP`, stopping with
         `taskkill /T` (then `/F`), the start page opened with `os.startfile`. Two tests
         (`tests/test_demo.py`) check the Windows branches, also on Linux
      4. GitHub Actions job `pytest-windows` (`windows-2025`, Python 3.12, no lint: the
         code is the same). Not yet run on GitHub when written: the first push shows
         whether more needs fixing; until then "runs on Windows" is a claim
      Found while preparing: Python on Windows does not default to UTF-8, so
      `tools/backup.py` (the manifest) and the demo's log files now name the encoding, and
      so do the tests (`read_text`/`write_text`); `test_project_path` used `/data/...`,
      not an absolute path on Windows (no drive letter), now built from the project's
      drive. Numbers: 424 tests (was 422): report (twice), Q&A, GenAI section (twice),
      requirements (NFR-20, which now also names Windows), tests/README.md, slide 9 and
      its notes (only those two text runs changed; checked with a render of the slide);
      the report exported again (4,944 words, unchanged). The KVK test that writes a
      CSV with \r\n on purpose now passes `newline=""`, so Windows does not make it \r\r\n
      **First run on GitHub (2026-12-03, commit d7c372f): Windows failed, 9 of 424.**
      Linux, lint and Docker passed. The main cause was a real bug, not only in the tests:
      table names were made with `str(path.relative_to(...))`, which gives `silver\t` on
      Windows. So the viewer did not find `?table=silver/kvk_company` (the demo's link),
      and the backup manifest and maintenance report had backslash names. Now
      `.as_posix()` everywhere a table name is made: `tools/backup.py` (manifest and
      archive names), `tools/maintenance.py`, `tools/lakehouse_viewer.py`, and
      `tools/inspect_lakehouse.py` (three places, not caught by a test but the same
      pattern). The tests: a `file:///D:/...` link is turned into a path with
      `url2pathname`; the Linux browser test also sets `demo.WINDOWS` to False;
      `/somewhere/else.zip` is built from the drive, as in `test_project_path`. Still
      424 tests (no new ones), so the documents and slide keep their number
      **Second run (commit b43a8b6): 1 of 424 failed on Windows**, the same pattern in
      `tests/test_demo.py` itself (`str(...relative_to(...))` for the KVK table name),
      hidden the first time because an earlier assertion in that test stopped it. Now
      `.as_posix()`; the tests and code were searched for other copies (none left that
      compare a relative name)
      **Third run (commit 6c13ed3): passed on Windows** (reported by the author,
      2026-12-03): all 424 tests on Linux and Windows, lint and the Docker build.
      "Runs on Windows" in INSTRUCTIONS.md is now checked by CI, not a claim

### pandas 3 (not supported; dropped from the open work 2026-11-19)
- What it would take: make the code work with pandas 3 (text columns are Arrow strings by default), then
      raise the pin in requirements.txt and regenerate constraints.txt. Known so far, in
      the clean 3.12 run: `build_dim_survey_measure` (pipeline/silver/cbs.py) adds a text
      column to one with empty values when it suffixes measure names with their era
      (73 of the 79 failures); about 5 smaller differences (a timestamp unit, a
      missing value compared as 'odd', Dagster's register job). The real data doesn't
      hit the first one today (silver --preview runs on pandas 3), the tests do
