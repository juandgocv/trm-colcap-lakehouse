# TRM and COLCAP Lakehouse

[![ci](https://github.com/juandgocv/trm-colcap-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/juandgocv/trm-colcap-lakehouse/actions/workflows/ci.yml)
[![pipeline](https://github.com/juandgocv/trm-colcap-lakehouse/actions/workflows/pipeline.yml/badge.svg)](https://github.com/juandgocv/trm-colcap-lakehouse/actions/workflows/pipeline.yml)

A medallion lakehouse (bronze, silver, gold) on Databricks, Delta Lake and Unity Catalog that
brings together the Colombian representative exchange rate (TRM, COP per USD) and the COLCAP
equity index, and produces a clean modelling dataset for time series work.

Author: Juan Diego Carreño Vásquez ([@juandgocv](https://github.com/juandgocv)), Data Science
student at Pontificia Universidad Javeriana.

## Thesis context

This repository is the data foundation of my undergraduate thesis, which models the volatility of
the COLCAP index using the TRM as an explanatory variable. The planned models are ARIMA, Prophet,
LSTM, Random Forest and XGBoost, together with Granger causality and cointegration tests. The gold
layer therefore provides returns, rolling realised volatility, a rolling correlation and lagged
features, plus explicit flags that say which rows have complete rolling windows and which TRM values
were carried forward.

## Architecture

```mermaid
flowchart LR
    A1[TRM: datos.gov.co 32sa-8pi3] --> GH
    A2[TRM fallback: BanRep SDMX DF_TRM] --> GH
    A3[COLCAP monthly: BanRep SDMX DF_COLCAP] --> GH
    A4[COLCAP daily: manual SUAMECA export] --> GH
    GH[GitHub Actions ingest\npython -m lakehouse.ingest] --> L[(UC Volume landing\nJSON lines + watermarks)]
    L --> B[Bronze\nAuto Loader + MERGE\nDelta, append-only]
    B --> S[Silver\ntyped, deduped, calendar aligned]
    S --> DQ1{DQ gate}
    DQ1 --> G[Gold\nfeatures, monthly, thesis view]
    G --> DQ2{DQ gate}
    DQ2 --> C1[Notebook]
    DQ2 --> C2[AI/BI dashboard]
    DQ2 --> C3[Power BI]
    B -. run log .-> O[(ops.pipeline_runs\nops.dq_results)]
    S -. run log .-> O
    G -. run log .-> O
    DQ1 -. results .-> O
    DQ2 -. results .-> O
```

Ingestion runs in GitHub Actions rather than inside Databricks because serverless egress on the Free
Edition may be restricted. Actions fetches the sources, writes JSON-lines files into a Unity Catalog
Volume through the Files API, then triggers the serverless job that does everything else.

## Repository layout

| Path | Purpose |
| --- | --- |
| `src/lakehouse/` | Python package: sources, ingest, bronze, silver, gold, quality, ops, calendar |
| `conf/dq_rules.yml` | Data quality rules (severity, thresholds) |
| `databricks.yml`, `resources/jobs.yml` | Databricks Asset Bundle: targets and serverless jobs |
| `jobs/setup.py` | Idempotent creation of schemas, volume and ops tables |
| `notebooks/gold_dashboard.py` | Databricks notebook with charts, DQ results and run log |
| `sql/dashboard_queries.sql`, `dashboards/README.md` | AI/BI dashboard queries and Power BI steps |
| `.github/workflows/` | `pipeline.yml` (weekday run), `ci.yml`, `probe.yml` (source probe) |
| `tests/` | pytest suite on synthetic fixtures |

## Data model

Default catalog is `workspace`; schemas are `trm_colcap_bronze`, `trm_colcap_silver`,
`trm_colcap_gold` and `trm_colcap_ops`. The prefix is a bundle variable (`dev_trm_colcap` in the dev
target).

| Table | Grain | Key | Description |
| --- | --- | --- | --- |
| `bronze.trm_raw` | one landed TRM validity row per extraction | `_record_hash` | Raw strings as landed plus `_ingested_at`, `_source_file`, `_record_hash`. Append-only. |
| `bronze.colcap_raw` | one landed daily COLCAP row per extraction | `_record_hash` | Parsed manual export rows (`trade_date`, `value`, `origin`) with the same metadata. |
| `bronze.colcap_monthly_sdmx` | one monthly index level per extraction | `_record_hash` | BanRep SDMX monthly COLCAP, kept for reconciliation. |
| `silver.trm_daily` | calendar date | `rate_date` | Validity ranges expanded to one row per date (weekend rates cover Saturday to Monday). Latest extraction wins. Columns: `trm`, `is_business_day`, `valid_from`, `valid_to`. |
| `silver.colcap_daily` | trading date | `trade_date` | Typed daily close, latest extraction wins. |
| `silver.market_daily` | Colombian business day or day with a COLCAP close | `trade_date` | COLCAP joined with TRM. Flags `is_col_holiday`, `colcap_missing`, `trm_missing`. `trm` is never filled; `trm_ffill` and `trm_is_filled` hold the forward-filled alternative. |
| `gold.market_features` | COLCAP trading day | `trade_date` | Simple and log returns, absolute return, realised volatility 5/21/63 (annualised with sqrt(252)), TRM volatility 21, rolling 63 day return correlation, lags 1 to 5 of both returns and of `colcap_vol_21`, `day_of_week`, `month`, `is_complete_window_*` and `is_complete_window`. |
| `gold.market_monthly` | month | `month_start` | Month-end closes, monthly returns, realised volatility, `is_complete_month`. |
| `gold.v_thesis_dataset` | COLCAP trading day | `trade_date` | View over `market_features` restricted to rows with complete windows. This is the modelling table. |
| `ops.pipeline_runs` | task execution | `run_id`, `task` | Status, timings, rows in and out, error message. |
| `ops.dq_results` | rule evaluation | `run_id`, `table_name`, `rule` | Pass or fail, failed count, JSON sample of bad keys. |

Delta table history gives versioning and time travel, for example
`SELECT * FROM workspace.trm_colcap_bronze.trm_raw VERSION AS OF 3` or
`DESCRIBE HISTORY workspace.trm_colcap_silver.market_daily`.

## Incremental processing and idempotency

- **Landing watermarks.** `landing/_state/watermarks.json` in the volume stores the last TRM
  `vigenciadesde` and the hashes of the COLCAP files already converted. TRM is requested with
  `$where=vigenciadesde > <watermark - 10 days>`, so recent revisions are re-read. The first run
  (or `--full-refresh`) loads the full history from 1991.
- **Bronze.** On Databricks, files are read with Auto Loader (`cloudFiles`, `availableNow`
  trigger, checkpoint in `landing/_checkpoints/`), so only new files are processed. Each micro-batch
  runs `foreachBatch` with an insert-only `MERGE` on `_record_hash` (SHA-256 of the business fields).
  Landing the same data twice, or re-reading the lookback window, never creates duplicates. A
  revised value has a different hash and is appended, so history is preserved.
- **Silver.** Reads only bronze rows newer than the table watermark (`_bronze_ingested_at`),
  recomputes dates from `min(new date) - 10 days` and `MERGE`s on the date key. Duplicates for a date
  are resolved by latest `_extracted_at_utc`.
- **Gold.** Detects the earliest changed market date, reads 70 trading days of history before it so
  every window is complete, recomputes from that date forward and `MERGE`s on `trade_date`. A test
  proves the incremental result equals a full recompute.
- **Full refresh.** `--full-refresh` (workflow input) re-reads all landed files as a batch (still
  idempotent) and recomputes silver and gold in full.

## Data quality

Rules live in `conf/dq_rules.yml` and are evaluated with Spark by `lakehouse.quality`. Every result
is appended to `ops.dq_results`. A failed rule with severity `error` raises
`PipelineDataQualityError`, which fails the task and stops downstream layers. Severities and
thresholds are configuration, not code.

| Table | Rule | Severity |
| --- | --- | --- |
| `silver.trm_daily` | not null keys, unique `rate_date` | error |
| `silver.trm_daily` | TRM within 500 to 10000 COP | error |
| `silver.trm_daily` | no gap longer than 5 consecutive Colombian business days | error |
| `silver.trm_daily` | latest date within 5 business days of today | warn |
| `silver.colcap_daily` | not null keys, unique `trade_date` | error |
| `silver.colcap_daily` | close within 300 to 5000 points | error |
| `silver.colcap_daily` | no gap longer than 5 consecutive business days | error |
| `silver.colcap_daily` | latest date within 5 business days of today (stale manual export) | warn |
| `silver.market_daily` | not null and unique key, TRM and COLCAP ranges | error |
| `gold.market_features` | not null keys, unique `trade_date`, volatility and correlation bounds | error |
| `gold.market_features` | `abs(log return) < 0.25` for COLCAP and TRM | warn |
| `gold.market_monthly` | unique month, not null close | error |
| `gold.market_monthly` | month-end close within 3 percent of BanRep SDMX monthly COLCAP | warn |

The gap rule counts missing business days with the Colombian holiday calendar (`holidays` package).
The BanRep SDMX reconciliation is a warning because the monthly series does not document whether it
is a month-end value or a monthly average.

## Orchestration and logging

- `.github/workflows/pipeline.yml` runs Monday to Friday at 13:23 UTC (08:23 in Bogota) and on
  demand, with inputs `full_refresh` and `target` (prod or dev). TRM and COLCAP only change on
  business days, and Monday's run picks up the TRM published for the weekend. Steps: check secrets,
  install, validate and deploy the bundle, run the idempotent setup job (manual runs and full
  refreshes only), land data in the volume, run the `trm_colcap_medallion` job, upload logs as an
  artifact. GitHub can start scheduled runs late, which the incremental loads absorb.
- The job chains `bronze`, `silver`, `dq_silver`, `gold`, `dq_gold` as serverless Python wheel
  tasks. An optional quartz schedule (07:00 America/Bogota) is defined but paused in every target, so
  the GitHub workflow is the only scheduled trigger and the job does not run twice.
- Every task writes a row to `ops.pipeline_runs` through a context manager, including failures with
  the error message. Logging is structured JSON on stdout.

## How to run

### Local development

Requires Python 3.10 or newer and a JDK 17 or newer.

```bash
pip install -r requirements-dev.txt
pip install -e . --no-deps
ruff check .
pytest                                  # real Delta Lake on local Spark
make e2e                                # ingest synthetic fixtures, then bronze to gold and DQ
```

If your machine cannot download the Delta jars from Maven (offline or restricted networks), set
`LAKEHOUSE_TABLE_FORMAT=parquet`. This development fallback emulates MERGE with an anti-join rewrite
and has no versioning. Production code paths default to Delta, and CI runs the tests on real Delta.

### Databricks setup

1. Create a Databricks Free Edition workspace. The default catalog is `workspace`.
2. Create a personal access token (Settings > Developer > Access tokens).
3. In the GitHub repository add the secrets `DATABRICKS_HOST` (for example
   `https://dbc-xxxx.cloud.databricks.com`) and `DATABRICKS_TOKEN`. An optional `SOCRATA_APP_TOKEN`
   secret raises the datos.gov.co rate limit.
4. Run the **pipeline** workflow manually (Actions > pipeline > Run workflow) with `full_refresh`
   enabled for the first full load. Later runs are incremental.
5. Provide daily COLCAP data (next section), then run the workflow again.

### Daily COLCAP: manual export

There is no documented free API for the daily COLCAP series, so this one step is manual.

1. Open the series page:
   <https://suameca.banrep.gov.co/estadisticas-economicas/informacionSerie/2500/indice_mercado_accionario_colcap>.
2. Select the full date range and use the page's download option to export the daily series as
   Excel or CSV.
3. Either upload the file to the volume folder `landing/colcap/manual/` (Catalog > workspace >
   trm_colcap_ops > landing > Upload to this volume), or convert it yourself with
   `python -m lakehouse.ingest colcap-file path/to/export.xlsx` (needs the Databricks credentials
   in the environment, or add `--local-dir`).
4. The next pipeline run converts new files to JSON lines (Spanish dates and decimal commas are
   handled), and bronze loads them incrementally. Re-processing the same file is a no-op. The
   freshness rule warns when the export gets stale.

`suameca.banrep.gov.co` serves an incomplete TLS certificate chain. This project never disables TLS
verification, which is another reason the export is done in a browser.

## Design decisions

- **Ingestion outside Databricks.** Free Edition serverless egress can be restricted. GitHub Actions
  has open egress, secrets handling and a scheduler, and the volume is written through the Files API.
- **No forward-fill in silver.** Filling hides missing data and invents observations. Silver keeps
  `trm` as observed and flags gaps. A separate `trm_ffill` column with `trm_is_filled` lets gold use
  a continuous series while the thesis can still exclude or control for filled rows.
- **No data in git.** The TRM is CC BY-SA 4.0 and Banco de la República's terms do not cover
  redistributing compilations or adaptations. The repository contains code and synthetic fixtures
  only. `.gitignore` blocks data file types.
- **Auto Loader plus MERGE.** Auto Loader's checkpoint avoids rereading files, and the `MERGE` on a
  content hash makes the whole path idempotent even if the checkpoint is lost or a file is landed
  twice.
- **Spark everywhere, calendar in Python.** Transformations and DQ are Spark. Only the small business
  calendar is generated in Python and joined as a table.
- **Manual files converted at ingest.** CSV and XLSX exports are parsed by tested Python code, so
  Spanish formats are handled in one place and bronze reads a single JSON-lines format.

## Limitations and future work

- **Free Edition compute quota.** Databricks Free Edition caps compute per account and gives no way to
  see what is left. When the cap is reached, Databricks refuses new job runs ("Triggering new runs ...
  is currently disabled temporarily") until it resets. The pipeline then fails with a clear message and
  the next run catches up, since loads are incremental. To stay under the cap, scheduled runs skip the
  setup job, the Databricks-side schedule stays paused, and the medallion job runs once a day on
  weekdays only.
- **Daily COLCAP is a manual step.** There is no documented API. The SUAMECA backend is undocumented
  and returned empty data in probes. The daily series depends on one export from a single provider, so
  there is single-source risk and the data can go stale. If BanRep exposes daily COLCAP through its
  SDMX service, ingestion can be automated and the manual path kept as fallback.
- **BanRep terms.** Statistics can be reproduced with source credit and access date, but compilations
  and adaptations are not covered and commercial use needs authorization. This is why no data is
  committed and why derived tables should stay private or be shared only with proper authorization.
- **TRM validity versus trading date.** A TRM is calculated on one business day and is valid from the
  following day, including weekends and holidays. Joining the rate valid on the trading date means the
  value was computed from the previous session. This alignment is a modelling choice to revisit in the
  thesis (for example lagging TRM by one trading day).
- **COLCAP methodology.** COLCAP replaced the IGBC as the main BVC index in 2013, and its basket and
  weighting rules are revised periodically. Levels are not strictly comparable across methodology
  changes, and the series has base dates that differ from other indices. There is survivorship in the
  sense that the index only contains the constituents of each period.
- **Exchange closures.** BVC closes on a few days that are not public holidays (for example 24 and 31
  December). The gap rule uses a tolerance of 5 business days instead of an exact calendar match.
- **SDMX monthly level semantics.** The monthly COLCAP level is not documented as month-end or
  average, so reconciliation is a warning with a configurable tolerance.
- **Free Edition limits.** Serverless-only compute, daily quotas and no SLA. A long full refresh may
  hit quotas, and the job should be considered best effort.
- **No slowly changing history.** Revisions beyond the 10 day lookback are not captured. Bronze keeps
  every version it sees, but silver resolves to the latest extraction only.
- **Verification status.** Local tests could only run with the parquet fallback in the sandbox where
  this was built (Maven was unreachable). The Delta `MERGE` path, Auto Loader, the Asset Bundle and the
  Actions workflows are exercised by CI and the first deployment, and had not been run end to end at
  the time of writing. The databricks CLI `bundle validate` has not been run locally.
- **Future work.** Great Expectations or DLT expectations instead of the custom rule engine; data
  contracts between layers; intraday data; integration tests on a real workspace in CI; alerting by
  email or Slack on DQ failures; cost tracking when moving off the Free Edition.

## Data sources and license

See [DATA_SOURCES.md](DATA_SOURCES.md) for attribution and terms. Code is released under the MIT
license (see [LICENSE](LICENSE)); the license does not apply to the data.
