-- =====================================================================
-- dashboard_queries.sql
--
-- Each section below is one Databricks SQL query, meant to be created
-- as a separate "Query" in Databricks SQL and added as a visualization
-- to a Lakeview dashboard. See DASHBOARD_SETUP.md for step-by-step
-- instructions, parameter (`:param`) configuration, and chart settings.
--
-- All queries read from experimentation_platform.gold.* and accept the
-- same set of dashboard-level parameters so they can share filters:
--   :start_date     date  (default = current_date() - 30)
--   :end_date       date  (default = current_date())
--   :experiment_id  text/dropdown (default = 'All')
--   :variant        text/dropdown (default = 'All')
--   :cohort         dropdown ['All','Power users','Non-power users']
--   :country        text/dropdown (default = 'All')
-- =====================================================================


-- ---------------------------------------------------------------------
-- Q1. Filter helper - distinct experiments (for the :experiment_id dropdown)
-- ---------------------------------------------------------------------
SELECT 'All' AS experiment_id
UNION ALL
SELECT DISTINCT experiment_id
FROM experimentation_platform.gold.gold_experiment_summary_daily
ORDER BY experiment_id;


-- ---------------------------------------------------------------------
-- Q2. Filter helper - distinct countries (for the :country dropdown)
-- ---------------------------------------------------------------------
SELECT 'All' AS country
UNION ALL
SELECT DISTINCT country
FROM experimentation_platform.gold.gold_power_users
WHERE country IS NOT NULL
ORDER BY country;


-- ---------------------------------------------------------------------
-- Q3. Funnel chart - step-by-step conversion for the selected
-- experiment / variant / cohort / date range.
-- Visualization: funnel chart (or bar chart) on `funnel_step`, value =
-- `users`; show `pct_of_top` / `pct_of_prev_step` as labels/tooltips.
-- ---------------------------------------------------------------------
WITH step_users AS (
  SELECT
    funnel_step_order,
    event_name AS funnel_step,
    SUM(users)  AS users
  FROM experimentation_platform.gold.gold_funnel_steps_daily
  WHERE event_date BETWEEN :start_date AND :end_date
    AND (:experiment_id = 'All' OR experiment_id = :experiment_id)
    AND (:variant = 'All' OR variant = :variant)
    AND (
      :cohort = 'All'
      OR (:cohort = 'Power users' AND is_power_user = true)
      OR (:cohort = 'Non-power users' AND is_power_user = false)
    )
    AND (:country = 'All' OR country = :country)
  GROUP BY funnel_step_order, event_name
)
SELECT
  funnel_step_order,
  funnel_step,
  users,
  ROUND(100.0 * users / FIRST_VALUE(users) OVER (ORDER BY funnel_step_order), 1)            AS pct_of_top,
  ROUND(100.0 * users / NULLIF(LAG(users) OVER (ORDER BY funnel_step_order), 0), 1)         AS pct_of_prev_step
FROM step_users
ORDER BY funnel_step_order;


-- ---------------------------------------------------------------------
-- Q4. Experiment lift table - latest available snapshot per experiment,
-- treatment vs. control.
-- Visualization: table. Conditional formatting on `lift_pct` (green if
-- positive) is a nice touch.
-- ---------------------------------------------------------------------
WITH latest AS (
  SELECT experiment_id, MAX(event_date) AS max_date
  FROM experimentation_platform.gold.gold_experiment_summary_daily
  WHERE event_date <= :end_date
  GROUP BY experiment_id
),
snapshot AS (
  SELECT s.*
  FROM experimentation_platform.gold.gold_experiment_summary_daily s
  JOIN latest l
    ON s.experiment_id = l.experiment_id
   AND s.event_date    = l.max_date
),
control AS (
  SELECT experiment_id, conversion_rate AS control_conversion_rate
  FROM snapshot
  WHERE variant = 'control'
)
SELECT
  s.experiment_id,
  s.experiment_name,
  s.variant,
  s.event_date                                                      AS as_of_date,
  s.total_exposed_users,
  s.cumulative_converters,
  ROUND(s.conversion_rate * 100, 2)                                  AS conversion_rate_pct,
  ROUND(s.revenue_per_exposed_user, 2)                               AS revenue_per_user,
  ROUND((s.conversion_rate - c.control_conversion_rate) * 100, 2)    AS lift_pp,
  ROUND(
    (s.conversion_rate - c.control_conversion_rate)
      / NULLIF(c.control_conversion_rate, 0) * 100, 2
  )                                                                   AS lift_pct
FROM snapshot s
LEFT JOIN control c ON s.experiment_id = c.experiment_id
WHERE (:experiment_id = 'All' OR s.experiment_id = :experiment_id)
ORDER BY s.experiment_id, s.variant;


-- ---------------------------------------------------------------------
-- Q5. Conversion rate trend over time (per experiment / variant).
-- Visualization: line chart, X = event_date, Y = conversion_rate_pct,
-- group/series = variant (and experiment_name if :experiment_id = 'All').
-- ---------------------------------------------------------------------
SELECT
  event_date,
  experiment_id,
  experiment_name,
  variant,
  active_users,
  ROUND(conversion_rate * 100, 2)         AS conversion_rate_pct,
  ROUND(revenue_per_exposed_user, 2)      AS revenue_per_user
FROM experimentation_platform.gold.gold_experiment_summary_daily
WHERE event_date BETWEEN :start_date AND :end_date
  AND (:experiment_id = 'All' OR experiment_id = :experiment_id)
  AND (:variant = 'All' OR variant = :variant)
ORDER BY event_date;


-- ---------------------------------------------------------------------
-- Q6. Daily active users overall (top-line health metric, independent
-- of any single experiment).
-- Visualization: line/area chart, X = event_date, Y = dau.
-- ---------------------------------------------------------------------
SELECT
  event_date,
  COUNT(DISTINCT user_id) AS dau
FROM experimentation_platform.gold.gold_power_users
WHERE event_date BETWEEN :start_date AND :end_date
  AND (:country = 'All' OR country = :country)
GROUP BY event_date
ORDER BY event_date;


-- ---------------------------------------------------------------------
-- Q7. Power-user count over time, by cohort dimension.
-- Visualization: stacked bar / line chart, X = event_date,
-- Y = power_users, group = platform (or country).
-- ---------------------------------------------------------------------
SELECT
  event_date,
  platform,
  country,
  COUNT(*) AS power_users
FROM experimentation_platform.gold.gold_power_users
WHERE is_power_user = true
  AND event_date BETWEEN :start_date AND :end_date
  AND (:country = 'All' OR country = :country)
GROUP BY event_date, platform, country
ORDER BY event_date;


-- ---------------------------------------------------------------------
-- Q8. Power-user list for beta targeting (most recent date in range).
-- Visualization: table, with a "download as CSV" for PMs to use as a
-- beta-invite list.
-- ---------------------------------------------------------------------
WITH latest AS (
  SELECT MAX(event_date) AS max_date
  FROM experimentation_platform.gold.gold_power_users
  WHERE event_date <= :end_date
)
SELECT
  p.user_id,
  p.event_date     AS as_of_date,
  p.trailing_7d_events,
  p.country,
  p.platform,
  p.plan_type
FROM experimentation_platform.gold.gold_power_users p
JOIN latest l ON p.event_date = l.max_date
WHERE p.is_power_user = true
  AND (:country = 'All' OR p.country = :country)
ORDER BY p.trailing_7d_events DESC;
