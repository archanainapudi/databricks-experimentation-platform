# Continuous Experimentation Platform — Prototype (Databricks on AWS)

A prototype that turns raw event/experiment-log data sitting in object
storage into clean, queryable funnel and experiment tables, refreshed
near-real-time, with a self-serve PM dashboard — replacing the
"wait for the analytics team's daily static report" workflow.

## Architecture

```
                 ┌──────────────────────────────────────────────┐
                 │  Raw landing zone (S3 / UC Volume)            │
                 │  experimentation_platform.raw.landing         │
                 │   ├── events/date=YYYY-MM-DD/...json          │
                 │   ├── experiment_assignments/...json          │
                 │   └── users/...json                           │
                 └───────────────────┬────────────────────────────┘
                                      │ Auto Loader (incremental)
                                      ▼
   BRONZE  (experimentation_platform.bronze)
   bronze_events · bronze_experiment_assignments · bronze_users
                                      │ dedupe, type, validate (expectations)
                                      ▼
   SILVER  (experimentation_platform.silver)
   silver_events · silver_experiment_assignments · silver_users
   silver_user_activity_daily
                                      │ enrich + aggregate
                                      ▼
   GOLD    (experimentation_platform.gold)
   gold_funnel_events · gold_funnel_steps_daily
   gold_experiment_summary_daily · gold_power_users
                                      │
                                      ▼
   Databricks SQL / Lakeview dashboard
   (filters: date range, experiment, variant, cohort, country)
```

All transformations are written as a single **Lakeflow Declarative
Pipeline** (formerly "Delta Live Tables") so the bronze → silver → gold
flow runs incrementally, with built-in data-quality expectations and a
visual lineage graph.

## Repository layout

```
setup/00_setup_catalog_schemas.sql      One-time Unity Catalog setup
data_generator/01_generate_synthetic_data.py
                                         Synthetic users / experiments / events generator
pipelines/transformations/01_bronze.py  Auto Loader ingestion
pipelines/transformations/02_silver.py  Cleaning, dedupe, validation
pipelines/transformations/03_gold.py    Funnel + experiment + power-user tables
dashboard/dashboard_queries.sql         SQL backing the PM dashboard
dashboard/DASHBOARD_SETUP.md            Step-by-step Lakeview dashboard build
databricks.yml                          Databricks Asset Bundle (optional one-shot deploy)
```

## AWS / Unity Catalog prerequisites

- A Databricks workspace on AWS with **Unity Catalog** enabled and at
  least one metastore admin account.
- A **SQL warehouse** (Serverless recommended) for the dashboard and ad
  hoc queries.
- Permission to create a catalog (or use an existing one + `CREATE
  SCHEMA`).
- This prototype defaults to a **UC-managed volume** for the "raw S3"
  landing zone, so no extra AWS setup is strictly required. If you want
  the landing zone to be a real bucket you control:
  1. Create an IAM role Databricks can assume with `s3:GetObject`,
     `s3:PutObject`, `s3:ListBucket`, `s3:DeleteObject` on the target
     bucket/prefix.
  2. In Databricks: **Catalog → External Data → Storage Credentials** →
     create a credential using that IAM role.
  3. **Catalog → External Data → External Locations** → register the
     `s3://your-bucket/experimentation-platform/raw` path using that
     credential.
  4. Uncomment "Option B" in `setup/00_setup_catalog_schemas.sql` and
     point `LOCATION` at that path.

## Setup — step by step

### 1. Create the catalog, schemas, and landing volume

Open `setup/00_setup_catalog_schemas.sql` in a Databricks SQL editor (or
a notebook with `%sql` cells) and run it. This creates:

- Catalog `experimentation_platform`
- Schemas `raw`, `bronze`, `silver`, `gold`
- Volume `experimentation_platform.raw.landing`

### 2. Generate synthetic data (backfill)

Import `data_generator/01_generate_synthetic_data.py` as a notebook (or
run it via `databricks bundle run generate_synthetic_data_backfill` —
see "Deploy with Asset Bundles" below). Run it once with the default
widget values:

- `num_users = 4000`
- `num_days = 21`
- `generate_dimensions = true`

This writes ~21 days of users, 3 synthetic A/B test assignments, and
funnel events (`app_open → view_home → view_product → add_to_cart →
begin_checkout → purchase`) to the landing volume as JSON.

The three baked-in experiments and their effects (so you know what the
dashboard *should* show once the pipeline runs):

| Experiment | Affects | Treatment effect |
|---|---|---|
| `exp_onboarding_v2` (Onboarding Flow V2) | `view_home` conversion | +5 pp |
| `exp_reco_algo_v3` (Recommendation Algo V3) | `view_product` conversion | +10 pp, plus +15% purchase revenue |
| `exp_checkout_redesign` (Checkout Redesign V2) | `purchase` conversion | +8 pp |

### 3. Create and run the Lakeflow Declarative Pipeline

1. **Workflows → Delta Live Tables / Pipelines → Create Pipeline**.
2. **Pipeline name**: `funnel-experimentation-pipeline`.
3. **Source code**: add all three files in `pipelines/transformations/`
   (or point at the folder — Databricks will pick up all notebooks/files
   inside).
4. **Destination**: Unity Catalog, catalog = `experimentation_platform`,
   target schema = `gold` (bronze/silver tables are also written here
   under the pipeline's internal schema unless you split them — for this
   prototype, a single target schema is simplest; the table names
   already carry the `bronze_`/`silver_`/`gold_` prefixes).
5. **Pipeline mode**: start with **Triggered**. For "near-real-time",
   either:
   - set the pipeline to **Continuous**, or
   - leave it Triggered and schedule it to run every 5-15 minutes
     (Pipeline settings → **Schedule**).
6. Click **Start**. On first run it processes the full backfill from
   step 2.

### 4. Verify the gold tables

In a SQL editor:

```sql
SELECT * FROM experimentation_platform.gold.gold_funnel_steps_daily LIMIT 20;
SELECT * FROM experimentation_platform.gold.gold_experiment_summary_daily ORDER BY event_date DESC LIMIT 20;
SELECT * FROM experimentation_platform.gold.gold_power_users WHERE is_power_user LIMIT 20;
```

You should see the `exp_reco_algo_v3` / `exp_checkout_redesign`
treatment variants with higher `conversion_rate` than their controls,
and a `gold_power_users` table with ~10% of users flagged
`is_power_user = true` per day.

### 5. Build the PM dashboard

Follow `dashboard/DASHBOARD_SETUP.md` to create the Databricks SQL
queries in `dashboard/dashboard_queries.sql` and assemble them into a
Lakeview dashboard with date-range, experiment, variant, cohort, and
country filters.

### 6. Simulate ongoing ("near-real-time") arrivals (optional, for demo)

To show the system continuously updating:

1. Schedule `data_generator/01_generate_synthetic_data.py` to run every
   15 minutes with `num_days=1`, `generate_dimensions=false`,
   `as_of_date=<today>` (each run appends a new batch of "today's"
   events).
2. Make sure the pipeline (step 3) is scheduled/continuous so it picks
   up the new files.
3. Set the dashboard refresh interval (step 5) to match.

PMs watching the dashboard will see funnel counts, DAU, and experiment
conversion rates tick up without anyone re-running a report.

## Deploy with Databricks Asset Bundles (optional, one-shot)

`databricks.yml` packages the pipeline + jobs above so you can deploy
everything with the CLI instead of clicking through the UI:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev

# one-time backfill
databricks bundle run -t dev generate_synthetic_data_backfill

# run the pipeline once to populate gold tables
databricks bundle run -t dev funnel_experimentation_pipeline

# optional: unpause the scheduled jobs in databricks.yml for a
# continuously-updating demo (simulate_continuous_event_arrival,
# run_pipeline_on_schedule)
```

Update `targets.dev.workspace.host` in `databricks.yml` to your AWS
workspace URL first, and run `databricks auth login` to authenticate.

## Extending toward production

- **Replace the generator** with the real event-collection
  pipeline writing to the same JSON/Delta layout (or adjust the bronze
  schemas in `01_bronze.py` to match your real event schema) — Auto
  Loader and the rest of the pipeline don't need to change.
- **More funnels**: add new step names to `FUNNEL_STEPS_ORDERED` /
  `FUNNEL_STEP_ORDER` in `02_silver.py` and `03_gold.py`, or generalize
  `gold_funnel_steps_daily` to take a funnel definition as a parameter
  table if you need multiple funnels (e.g., onboarding vs. purchase).
- **More experiments**: experiments are entirely data-driven via
  `silver_experiment_assignments` — no pipeline code changes needed to
  add a new experiment, as long as assignment events land in
  `raw/landing/experiment_assignments`.
- **Access control**: grant PMs `USE CATALOG`, `USE SCHEMA`, and
  `SELECT` only on the `gold` schema (and the SQL warehouse), keeping
  `bronze`/`silver` and the landing volume restricted to the data
  engineering role.
- **Alerting**: add a Databricks SQL Alert on
  `gold_experiment_summary_daily` (e.g., notify when `lift_pp` crosses a
  significance-adjusted threshold) to flag experiment results
  proactively instead of waiting for someone to open the dashboard.
