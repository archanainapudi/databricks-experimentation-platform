# PM dashboard setup (Databricks SQL / Lakeview)

Goal: a self-serve dashboard where a PM can pick a date range, an
experiment, a variant, and a cohort (power users / country) and see the
funnel, experiment lift, and trend lines update — no analyst required.

## 0. Prerequisites

- The Lakeflow Declarative Pipeline (`pipelines/transformations`) has run
  at least once and the `experimentation_platform.gold.*` tables exist
  and contain data.
- A running **SQL warehouse** (Serverless recommended for fast,
  near-real-time refreshes). Any PM who will view the dashboard needs
  `CAN USE` on this warehouse and `SELECT` on `experimentation_platform.gold.*`
  (grant via Unity Catalog, see README.md).

## 1. Create the dashboard-level parameters

In Databricks SQL, parameters defined on a query become dashboard
filters when the same parameter name is reused across queries (Lakeview
lets you promote a query parameter to a dashboard-wide filter).

Create these parameters (name → type → default):

| Parameter        | Type            | Default                              |
|-------------------|----------------|----------------------------------------|
| `start_date`     | Date            | `current_date() - INTERVAL 30 DAYS`  |
| `end_date`       | Date            | `current_date()`                     |
| `experiment_id`  | Dropdown (Query-based) | `'All'`                        |
| `variant`        | Dropdown        | `'All'`, `'control'`, `'treatment'`  |
| `cohort`         | Dropdown        | `'All'`, `'Power users'`, `'Non-power users'` |
| `country`        | Dropdown (Query-based) | `'All'`                        |

For the **query-based dropdowns** (`experiment_id`, `country`), use Q1
and Q2 from `dashboard_queries.sql` as the dropdown's source query.

## 2. Create the SQL queries

In **Databricks SQL → Queries → Create Query**, create one query per
section in `dashboard_queries.sql` (Q1-Q8). For each query:

1. Paste the SQL for that section.
2. Databricks SQL auto-detects the `:param` placeholders and creates
   query parameters of the same name — make sure the names match
   exactly across all 8 queries so they can be linked to the shared
   dashboard filters in step 4.
3. For Q1/Q2 (dropdown sources), no parameters are needed.
4. Run each query once to confirm it returns rows.

Suggested query names:

| Query | Name |
|---|---|
| Q1 | `_dim_experiments` (hidden/helper) |
| Q2 | `_dim_countries` (hidden/helper) |
| Q3 | `Funnel - step conversion` |
| Q4 | `Experiment lift (latest)` |
| Q5 | `Experiment conversion trend` |
| Q6 | `Daily active users` |
| Q7 | `Power users over time` |
| Q8 | `Power user beta list` |

## 3. Build the Lakeview dashboard

1. Go to **Dashboards → Create dashboard**, name it e.g. **"Product
   Experimentation & Funnels"**.
2. Add a **filter widget** for each dashboard parameter
   (`start_date`/`end_date` as a date-range filter, `experiment_id`,
   `variant`, `cohort`, `country` as dropdown filters). When adding each
   filter, link it to the corresponding parameter on every query
   widget below.
3. Add visualizations, one per query:

   - **Funnel - step conversion (Q3)** → Funnel chart or horizontal bar
     chart. X/category = `funnel_step` (ordered by `funnel_step_order`),
     value = `users`. Add `pct_of_top` and `pct_of_prev_step` as data
     labels so PMs see both overall and step-over-step drop-off.
   - **Experiment lift (latest) (Q4)** → Table. Add conditional
     formatting on `lift_pct` (green ≥ 0, red < 0) so wins/losses are
     obvious at a glance.
   - **Experiment conversion trend (Q5)** → Line chart. X = `event_date`,
     Y = `conversion_rate_pct`, group/series by `variant` (and by
     `experiment_name` when `experiment_id = 'All'`).
   - **Daily active users (Q6)** → Line or area chart. X = `event_date`,
     Y = `dau`. This is the top-line health metric, independent of any
     experiment.
   - **Power users over time (Q7)** → Stacked bar or line chart. X =
     `event_date`, Y = `power_users`, group by `platform`.
   - **Power user beta list (Q8)** → Table with the built-in "Download as
     CSV" button enabled, so PMs can export a beta-invite list directly.

4. Arrange widgets: put the date-range and dropdown filters at the top,
   funnel + DAU + lift table in the main row, trend + power-user
   widgets below.

## 4. Set a refresh schedule

Dashboard → **Schedule** → set a refresh interval (e.g., every 15-60
minutes) matching how often the Lakeflow pipeline runs (see
`README.md` for the pipeline's "near-real-time" trigger interval).
This is what gives PMs a near-real-time view without an analyst running
anything manually.

## 5. Share with PMs

Dashboard → **Share** → add the PM group with **Can View**. Because the
warehouse and underlying gold tables are governed by Unity Catalog, PMs
only ever see the dashboard and the aggregated gold tables — not raw
event data — unless you explicitly grant broader access.

## 6. (Optional) Import as a Lakeview JSON definition

If you'd rather define the dashboard as code, export an existing
dashboard via **Dashboard → ⋮ → Export → Download JSON (.lvdash.json)**
once you've built it manually as above, then check that file into this
repo (e.g. `dashboard/product_experimentation.lvdash.json`) so it can be
recreated via the Databricks CLI:

```bash
databricks lakeview create --json @dashboard/product_experimentation.lvdash.json
```

Hand-writing the `.lvdash.json` from scratch is possible but brittle
across Databricks releases — building it once in the UI and exporting is
the more reliable path for this prototype.
