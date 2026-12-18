# CBS & KVK Lakehouse

A data platform for an **income-protection insurer**, built as the assignment for the
Erasmus course *Data and AI Engineering*. It collects Dutch business statistics from
**CBS** (Statistics Netherlands) and the **KVK** business register, refines them in three
layers, and prepares tables for a dashboard that answers one question:

> **Which company characteristics (sector, size class) go together with higher sickness
> absence?**

The insurer's own benchmarks are built on privacy-sensitive data and can't be used here,
so this project uses public CBS figures instead: free of privacy risk, covering the whole
market. A **data analyst** uses the dashboard to find the risks per SBI sector and size
class; through their manager, the findings reach **risk management** (portfolio, premiums)
and **account managers** (prevention advice to employer clients). The organisation, its
need, the goals and the boundaries are in
[docs/PROJECT.md](docs/PROJECT.md#the-organisation-and-its-need).

Everything runs locally in Python, without a database server or Spark: the data is stored
as [Delta Lake](https://delta.io) tables in the folder `lakehouse/`.

### Start here (for the teacher)

Four things, about 20 minutes, in this order:

1. **The report**: [`docs/rapport.md`](docs/rapport.md) (Dutch; also as Word and PDF with
   `python -m tools.export_report`). Chapter 5 evaluates the result critically, including
   a backtest of the model.
2. **The model and its validation**: [phase 4 in gold's README](pipeline/gold/README.md#phase-4--model-design-and-testing-the-risk-index):
   the risk index, why no machine learning, the tests, and the backtest (a *higher* or
   *lower* verdict held a year later in all 440 cases; the trend describes, it doesn't
   predict).
3. **Proof that it works**: [the six phases, each with its README](#the-six-phases-each-with-its-readme),
   [`tests/README.md`](tests/README.md) (every test, run by GitHub Actions on every push,
   plus a weekly vulnerability scan) and [`docs/requirements.md`](docs/requirements.md)
   (every requirement with its status and the test that verifies it).
4. **How GenAI was used**: [`docs/genai_use.md`](docs/genai_use.md): which decisions were
   the author's, how the output was checked, and eight real mistakes that were caught.

To see it running: the dashboard (`streamlit run dashboard/app.py`), page *Risk index*.
To look inside: the **lakehouse viewer** (every table with its data quality,
`python -m tools.lakehouse_viewer`) and the **lineage explorer** (where every column comes
from, `docs/lineage_explorer.html` in a browser); both are explained in
[INSTRUCTIONS.md, section 4](INSTRUCTIONS.md#4-look-at-the-results).

| Document | What it's for |
|---|---|
| [`INSTRUCTIONS.md`](INSTRUCTIONS.md) | Every command: the whole pipeline or one part, by hand, with Dagster or in Docker; maintenance, backup, tests |
| [`docs/PROJECT.md`](docs/PROJECT.md) | The design: sub-questions, data sources, and *why* each choice was made |
| [`docs/rapport.md`](docs/rapport.md) | The assignment report, in Dutch (≤5000 words) |
| [`docs/requirements.md`](docs/requirements.md) | Stakeholders, use cases, requirements with status and the test that verifies each |
| [`docs/privacy_and_risks.md`](docs/privacy_and_risks.md) | GDPR, DPIA, other rules (KVK terms, EU AI Act), the risk register |
| [`docs/cloud_design.md`](docs/cloud_design.md) | A design (not built) for running the project on Azure |
| [`docs/genai_use.md`](docs/genai_use.md) | How generative AI (Claude) was used, checked, and where it went wrong |
| [`docs/bronze_to_silver.md`](docs/bronze_to_silver.md) | How bronze becomes silver, table by table, with real examples |
| [`docs/lineage.md`](docs/lineage.md), [`lineage_explorer.html`](docs/lineage_explorer.html) | Column lineage bronze → silver → gold, generated from `tools/lineage.py`: tables, diagrams, and an interactive explorer |
| [`docs/presentatie.html`](docs/presentatie.html), [`presentatie.pdf`](docs/presentatie.pdf) | The 5-minute presentation (Dutch), one scrolling story: download the HTML and open it in any browser (arrow down = next step, N = speaker notes), or read the PDF |
| [`docs/demo.md`](docs/demo.md), [`qa_practice.md`](docs/qa_practice.md), [`presentatie.pptx`](docs/presentatie.pptx) | The live demo for the questions afterwards, practice questions, and the earlier 15-minute slides |
| [`TODO.md`](TODO.md) | Open work, and a log of every decision and real run, including the code review |

## Concepts in two minutes

**Bronze, silver, gold (the "medallion" pattern).** Data moves through three layers, each
with one job:

- **Bronze** stores the data *exactly as received*, plus where and when it came from.
  Nothing is interpreted yet, so any later step can be redone without asking the source
  again.
- **Silver** cleans and types the data, gives codes a meaning (which key is a sector,
  which a size class), and links the sources together.
- **Gold** shapes silver into the tables the dashboard needs, with the comparisons
  already calculated (difference from national, ranking, change versus last year).

**Delta Lake.** A table format on top of Parquet files. Its transaction log
(`_delta_log/`) makes a write all-or-nothing and keeps earlier versions readable ("time
travel"). The `deltalake` package reads and writes it from plain Python.

**Idempotent ingestion.** Running a script twice never creates duplicates or requests the
same data twice: every bronze script logs what it loaded and skips it next time.

## How it fits together

```
cbs-kvk-lakehouse/
├── pipeline/       the data flow, one subfolder per layer
│   ├── bronze/     sources -> bronze: cbs.py, reference.py (SBI crosswalk), kvk.py, kvk_agent.py
│   ├── silver/     bronze -> silver: cbs.py, kvk.py
│   ├── gold/       silver -> gold: build.py (incl. the risk index)
│   └── common/     config.py (settings), paths.py (folders), publish.py (all-or-nothing publishing), runlog.py
├── checks/         data checks before writing, layer checks, freshness, quarantine (see its README)
├── dashboard/      the Streamlit app; reads the gold tables only
├── orchestration/  Dagster: schedules, automatic rebuilds, blocking checks
├── tools/          inspect, viewer, maintenance, backup, lineage, backtest, demo, report export
├── tests/          pytest
├── docs/           design, report, requirements, privacy, lineage
├── config.yaml     every setting in one file
└── lakehouse/, inbox/, backups/    the data, the KVK uploads, the backups (not in git)
```

```
 SOURCES                  BRONZE                   SILVER                    GOLD
 (outside)                as received              cleaned, typed            dashboard-ready

 CBS OData API ─────► bronze/cbs.py ───────┐
 (tables +                lakehouse/bronze/  ├──► silver/cbs.py ─────────┐
  code lists)                                │    dimensions,            │
 CBS crosswalk xlsx ─► bronze/reference.py ─┘    facts, SBI crosswalk   ├──► gold/build.py ──► dashboard/
 (SBI 2008 -> 2025)       bronze/reference/            │                 │    tables            (Streamlit)
                                                       │ crosswalk       │
 KVK zip in inbox/kvk ─► bronze/kvk.py ────────────► silver/kvk.py ─────┘
 (1.9M companies)         bronze/kvk/              kvk_company
                          (Ollama agent or --inbox)
```

- Each arrow is a script reading the layer on its left and writing the one on its right.
  The scripts don't call each other; they share data only through `lakehouse/`, so they
  run in order: by hand, or by Dagster on a schedule and only when new data arrived.
- `silver/kvk.py` needs the SBI crosswalk from silver CBS, because KVK codes companies in a
  newer classification (SBI 2025) than CBS (SBI 2008).
- Data quality is built in at every step: checks before writing (a failed batch goes to
  `lakehouse/quarantine/` with a report and is retried next run), silver and gold
  published all-or-nothing through a staging folder, a `run_id` on every row that joins
  to the run log (when, which code version, which inputs), and blocking checks in Dagster
  before the next layer is built.

### The data model

**Silver** is star-schema-like: CBS facts point to shared dimensions; the mapping tables
and KVK companies sit outside the star (KVK companies get an SBI 2008 code through the
crosswalk). Databricks usually puts the star schema in gold; here silver is the
conformed layer Databricks describes ("matched, merged, conformed", with
"cross-reference tables"), and gold holds the business logic and is the only layer the
dashboard reads ([Databricks glossary](https://www.databricks.com/glossary/medallion-architecture)).
The diagram shows each table's key (PK), the
columns that point to another table (FK) and the main value; all columns are in
[docs/lineage.md](docs/lineage.md).

```mermaid
erDiagram
    dim_period {
        string period_key PK
        string period_type
        string period_label
    }
    dim_sector {
        string sector_key PK
        string sbi_code
        string sector_name
        string sbi_level
    }
    dim_company_size {
        string size_key PK
        string size_range
        string size_band
    }
    dim_survey_measure {
        string source_table PK
        string measure_key PK
        string measure_name
        string topic_group
    }
    map_characteristic {
        string source_table PK
        string characteristic_key PK
        string member_type
        string sector_key FK
        string size_key FK
    }
    fct_absence_rate {
        string period_key PK, FK
        string characteristic_key PK, FK
        string sector_key FK
        string size_key FK
        double absence_pct
    }
    fct_absence_survey {
        string source_table PK, FK
        string period_key PK, FK
        string characteristic_key PK, FK
        string measure_key PK, FK
        string sector_key FK
        string size_key FK
        double value
    }
    fct_business_count {
        string period_key PK, FK
        string sector_key PK, FK
        string measure_key PK
        string size_key FK
        long count
    }
    map_sbi2008_sbi2025 {
        string sbi2008_code PK
        string sbi2025_code PK
        string link_type
    }
    kvk_company {
        long source_row_number PK
        string batch_id
        string main_activity_codes
        string sbi_mapping
        string sbi2008_code
        string sbi2008_section
    }

    dim_period ||--o{ fct_absence_rate : period_key
    dim_period ||--o{ fct_absence_survey : period_key
    dim_period ||--o{ fct_business_count : period_key
    map_characteristic ||--o{ fct_absence_rate : characteristic_key
    map_characteristic ||--o{ fct_absence_survey : characteristic_key
    dim_survey_measure ||--o{ fct_absence_survey : measure_key
    dim_sector |o--o{ fct_absence_rate : sector_key
    dim_sector |o--o{ fct_absence_survey : sector_key
    dim_sector ||--o{ fct_business_count : sector_key
    dim_sector |o--o{ map_characteristic : sector_key
    dim_company_size |o--o{ fct_absence_rate : size_key
    dim_company_size |o--o{ fct_absence_survey : size_key
    dim_company_size |o--o{ fct_business_count : size_key
    dim_company_size |o--o{ map_characteristic : size_key
    map_sbi2008_sbi2025 }o..o{ kvk_company : "SBI 2025 to 2008"
    dim_sector |o..o{ kvk_company : "sbi_code = sbi2008_code"
```

How to read it:

- A row is about a sector *or* a size class (`member_type`), so `sector_key` and `size_key`
  are each empty in part of the rows (`|o`: zero or one).
- `fct_absence_rate` (80072NED) has no `source_table` column. Its `characteristic_key`
  points to the rows of `map_characteristic` with `source_table` 80072NED.
- The dashed lines are lookups, not keys. `kvk_company` gets its `sbi2008_code`
  through the crosswalk, when the translation is unambiguous (`sbi_mapping`). That code
  matches a `dim_sector.sbi_code`.
- `kvk_company` holds the newest KVK upload only, so its row number in that upload is
  the key.

Checked on the lakehouse of 19 Nov 2026: every key above points to an existing row (no
orphans).

**Gold** has no joins on purpose. Each table is one chart's data, with names and labels
copied in, so the dashboard reads a single table. The key (PK) gives the grain: for
example, `gold_risk_index` has one row per basis, group type and group.

```mermaid
erDiagram
    gold_risk_index {
        string basis PK
        string group_type PK
        string group_key PK
        double relative_risk
        string assessment
    }
    gold_risk_index_history {
        string period_key PK
        string group_type PK
        string group_key PK
        double relative_risk
    }
    gold_absence_by_sector {
        string period_key PK
        string sector_key PK
        double absence_pct
        double diff_from_national_pp
    }
    gold_absence_by_size {
        string source_table PK
        string period_key PK
        string member_type PK
        string size_key PK
        double value
    }
    gold_absence_profile {
        string period_key PK
        string characteristic_key PK
        string measure_key PK
        double value
        string direction
    }
    gold_business_context {
        string period_key PK
        string sector_key PK
        string size_band PK
        long businesses
    }
    gold_kvk_context {
        string legal_form PK
        string sbi2008_section PK
        long active_companies
        double median_age_years
    }
```

`period_key` and `sector_key` in gold hold the same values as in silver's dimensions.

### The six phases, each with its README

The course describes data and AI engineering as six phases. Each has a README next to its
code: what the phase does, the design decisions, how to run it, and a **proof of
working** (the test command and what to expect). Every script also starts with a
docstring that explains it in detail.

| Phase | README | In this project |
|---|---|---|
| 1. Ingestion | [pipeline/bronze/](pipeline/bronze/README.md) | CBS API, the SBI crosswalk, the KVK file with an AI intake agent; checks and quarantine before writing |
| 2. Transformation | [pipeline/silver/](pipeline/silver/README.md) | typed dimensions and facts; KVK companies translated to SBI 2008; edge cases flagged |
| 3. Serving | [pipeline/gold/](pipeline/gold/README.md), [dashboard/](dashboard/README.md) | the gold tables; the Streamlit dashboard for the data analyst |
| 4. Model design and testing | [pipeline/gold/](pipeline/gold/README.md#phase-4--model-design-and-testing-the-risk-index), [tests/](tests/README.md) | the risk index (a white-box model) and how everything is tested |
| 5. Model integration | [pipeline/silver/](pipeline/silver/README.md#phase-5--model-integration) | CBS and KVK joined through the SBI crosswalk; absence with business counts; an LLM inside the KVK intake |
| 6. Deployment and monitoring | [orchestration/](orchestration/README.md) | Dagster schedules and checks, Docker Compose, GitHub Actions, the run log |

## Quick start

Linux, macOS or Windows, Python 3.11 or newer, about 2 GB free memory. The commands below
are for Linux and macOS; on Windows (PowerShell) activate the environment with
`.venv\Scripts\Activate.ps1` and leave out `.venv/bin/`, as described in
[INSTRUCTIONS.md, On Windows](INSTRUCTIONS.md#on-windows). Every command, and what to do
on other setups, is in [INSTRUCTIONS.md](INSTRUCTIONS.md).

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt          # exact versions (requirements.txt, constraints.txt)

.venv/bin/python -m pipeline.bronze.cbs                # CBS API -> bronze
.venv/bin/python -m pipeline.bronze.reference          # SBI crosswalk -> bronze
.venv/bin/python -m pipeline.bronze.kvk --inbox        # KVK zip in inbox/kvk/ -> bronze (asks YES)
.venv/bin/python -m pipeline.silver.cbs                # -> silver
.venv/bin/python -m pipeline.silver.kvk                # -> silver (needs silver CBS)
.venv/bin/python -m pipeline.gold.build                # -> gold
.venv/bin/python -m tools.inspect_lakehouse            # check the result
.venv/bin/streamlit run dashboard/app.py               # the dashboard: http://localhost:8501

.venv/bin/pytest                                       # the tests (no internet needed)
```

The KVK zip comes from
<https://www.kvk.nl/download/kvk-open-dataset-basis-bedrijfsgegevens.zip>. Every step can be
repeated safely: it only does work when something is new. To run it all automatically:
Dagster ([INSTRUCTIONS §5](INSTRUCTIONS.md#5-run-it-automatically-dagster)) or Docker
Compose ([§6](INSTRUCTIONS.md#6-run-everything-in-docker)); for the live demo,
`python -m tools.demo` starts everything at once.

## Configuration

All settings are in [`config.yaml`](config.yaml): paths, the CBS tables and start year, the
KVK and crosswalk URLs, the Ollama model, the risk-index thresholds, schedules and
retention.

**How a setting reaches the code.** Every script imports
[`pipeline/common/config.py`](pipeline/common/config.py), which reads the settings once,
when the script starts, in this order (a later source wins):

1. `config.yaml` (or the file named in the environment variable `LAKEHOUSE_CONFIG`)
2. `config.local.yaml` next to it, if there is one (not in git): your own overrides
3. environment variables `LAKEHOUSE__<SECTION>__<KEY>`, e.g. `LAKEHOUSE__CBS__START_YEAR=2022`
   for `start_year` under `cbs:` (Docker Compose sets the Ollama address this way)

The result is one dictionary, `settings`, that the modules read, e.g.
`settings["cbs"]["start_year"]`. An override may only use a name that exists in
`config.yaml`, so a misspelled setting stops the script with an error instead of being
ignored. Folders are looked up when the code runs, not when a module is imported: the
code asks [`pipeline/common/paths.py`](pipeline/common/paths.py) (`lakehouse().gold`), which
reads `paths.lakehouse` from `settings` at that moment. That is how the tests point every
layer at a temporary folder by changing three settings, and how `run(lakehouse=...)`
builds in another folder, such as a copy.

## Known limitations

- **Sector and size are separate.** CBS publishes absence per sector *or* per size class,
  never per combination, so "small construction companies" can't be shown.
- **KVK has no company number** in the open dataset: companies can't be followed between
  uploads, only counted. Silver therefore holds the newest upload only; bronze keeps the
  older ones.
- **The KVK sector of 10% of active companies is not determined**, because their codes
  can't be translated to SBI 2008 unambiguously; they are marked, not guessed.
- **Provisional figures** (the latest CBS periods) can still change; they are marked, and
  the dashboard can show final figures only.
- **A known library issue, worked around:** `deltalake` could crash while Python shut down
  right after reading a table (exit code 134, after the work was done).
  `pipeline/common/config.py` pauses 0.1 s at exit, which prevents it (TODO.md, "Known
  issues").

## Sources and licence

- CBS StatLine tables 80072NED, 86009NED, 81589NED and the SBI 2008 – SBI 2025 crosswalk:
  © CBS, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
- KVK Handelsregister Open Dataset Basis Bedrijfsgegevens: © KVK, CC BY 4.0.
