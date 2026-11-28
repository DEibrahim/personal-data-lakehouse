# Personal Data Lakehouse

An end-to-end data engineering project built on my own personal data, running on Databricks (Delta Lake, Spark SQL, PySpark) with Python for parsing and testing.

I log things as free-text notes. Python parsers turn them into structured rows, a Bronze → Silver → Gold pipeline models them, SQL data-quality checks guard the output, and a Databricks Job orchestrates every domain as an independent task.

## Domains

| Domain | Schema | What it tracks |
|---|---|---|
| Gym | `workspace.gym` | Workout sets, weekly volume, estimated 1RM, planned vs actual sets per muscle group |
| Study | `workspace.study` | Study sessions per topic, weekly hours, course start and completion dates |

Each domain has its own parser, notebook and schema. The Bronze → Silver → Gold pattern is shared, so adding a new domain means adding a parser and a notebook.

## Architecture: gym

```mermaid
flowchart LR
  A[Workout notes: free text] --> B[Python parser: src/parser.py]
  B --> C[workouts.csv in UC Volume]
  C --> D[(bronze_workouts)]
  D -->|MERGE INTO| E[(silver_workouts)]
  E --> F[(gold_weekly_progress)]
  E --> G[(gold_planned_vs_actual)]
  P[program.csv] --> H[(bronze_program)] --> I[(silver_program)] --> J[(gold_planned_sets)] --> G
  E --> Q{{Data quality checks}}
  I --> Q
  Q --> R[(dq_results)]
  F --> S[Dashboard]
  G --> S
  R --> S
```

## Architecture: study

```mermaid
flowchart LR
  N[Study notes: free text] --> P[Python parser: src/study_parser.py]
  P --> S1[study_sessions.csv] --> B1[(bronze_sessions)] -->|MERGE INTO| V1[(silver_sessions)] --> G1[(gold_weekly_hours)]
  P --> S2[study_completions.csv] --> B2[(bronze_completions)] -->|MERGE INTO| V2[(silver_completions)]
  V1 --> G2[(gold_courses)]
  V2 --> G2
```

Study notes look like this. A `done` line closes a course, and a course without one shows as in progress:

```
2026-10-19
Associate SQL in Data Engineer 90 min joins
2026-10-28
done Associate SQL in Data Engineer
```

## Layers

| Layer | Gym tables | Study tables |
|---|---|---|
| Bronze | `bronze_workouts`, `bronze_program` | `bronze_sessions`, `bronze_completions` |
| Silver | `silver_workouts`, `silver_program` | `silver_sessions`, `silver_completions` |
| Gold | `gold_weekly_progress`, `gold_planned_sets`, `gold_planned_vs_actual`, `gold_weight_progress` | `gold_weekly_hours`, `gold_courses` |

Silver tables load incrementally with `MERGE INTO`, so re-running the pipeline never duplicates rows and corrected entries are updated in place.

## Data quality

For the gym domain, SQL checks write to `dq_results` (unmapped exercises, weight and reps out of range, future dates, duplicate sets). A final notebook cell raises an error if any check fails, so the Databricks Job stops instead of publishing bad data.

## Orchestration and CI

- A Databricks Job runs one task per domain (`run_pipeline` for gym, `run_study` for study). The tasks are independent, so a failure in one does not stop the other.
- GitHub Actions runs the parser unit tests (`pytest`) on every push.

## Dashboards (Gym & Study)

Exported PDFs of the published **Personal Lakehouse - Gym & Study** dashboard:

- [Overview dashboard](docs/overview-dashboard.pdf)
- [Gym dashboard](docs/gym-dashboard.pdf)
- [Study dashboard](docs/study-dashboard.pdf)

The published dashboard in this workspace is **Personal Lakehouse - Gym & Study** (dashboard ID `01f1eb2ce4541651a9c2d1eb77605dec`). Its source is `dashboards/personal_lakehouse.lvdash.json`.

## Repository layout

```
notebooks/gym_medallion.py        Gym notebook (pipeline, SQL, checks)
notebooks/study_lakehouse.ipynb   Study notebook
src/parser.py                     Gym notes parser
src/study_parser.py               Study notes parser
tests/                            Parser unit tests
.github/workflows/tests.yml       CI
docs/dashboard.png                Dashboard screenshot
```

## Run locally (tests)

```
pip install pytest
python -m pytest -q
```

## Run on Databricks

1. Add this repo as a Git folder in the workspace.
2. Open a notebook from `notebooks/` and run the cells in order, or run both as tasks of one Job.

### Deploy the bundle (Job + dashboard)

`databricks.yml` defines one Job with two independent serverless notebook tasks (`run_pipeline`, `run_study`) and an AI/BI dashboard whose source is `dashboards/personal_lakehouse.lvdash.json`. The dashboard has three pages — **Overview** (cross-domain KPIs, trends, data-quality violations, course progress table), **Gym** (volume, est. 1RM, planned vs actual by muscle group), and **Study** (weekly hours, topic mix, course progress) — reading only from the gold tables and `dq_results`.

```bash
# Install the CLI (Windows): choco install databricks-cli
databricks auth login --host https://<workspace-url>
databricks bundle validate --var warehouse_id=<sql-warehouse-id>
databricks bundle deploy --var warehouse_id=<sql-warehouse-id>
databricks bundle run personal_lakehouse
```

The dashboard queries `workspace.gym.*` and `workspace.study.*` gold tables, so its numbers refresh the next time someone opens it after the Job runs. The Job has a daily 06:00 UTC schedule that is **paused by default** — unpause it in the Jobs UI if you want automatic refreshes. If your workspace has no serverless compute, replace the serverless notebook tasks in `databricks.yml` with `existing_cluster_id: <cluster-id>`.

If you don't have a SQL warehouse yet, create one in the workspace UI first. Do not put tokens or warehouse credentials in the repo; use the CLI profile / OAuth.

### Keep dashboard edits in sync

The dashboard is versioned as `dashboards/personal_lakehouse.lvdash.json`. Choose one source of truth:

- **Edit JSON locally** (recommended for version control): change the file, then `databricks bundle deploy --var warehouse_id=<id> --force`.
- **Edit in the Databricks UI**: pull the changes back into the JSON with `databricks bundle generate dashboard --resource personal_lakehouse_dashboard --force --watch`, then commit the file. Without this step, UI edits are not reflected in the local file and a later deploy will report a conflict. Source: https://docs.databricks.com/aws/en/dev-tools/bundles/resources#dashboards

Both the notebooks and the dashboard source live in the Git folder, so ordinary Git commit/push/pull syncs code and dashboard *drafts* between local and workspace. Git does not track publishing, scheduling, or warehouse selection — manage those with the bundle or the UI. Switching branches in a Git folder can delete and recreate dashboards with new IDs, breaking published links. Source: https://docs.databricks.com/aws/en/dashboards/automate/git-support

## Possible next steps

- Keep notes as files in the Volumes so scheduled runs pick up new entries without editing a notebook.
- Make Bronze append-only (Auto Loader).
- Log skipped parser lines to a table and add them to the checks.
- Add data-quality checks and a dashboard for the study domain.
