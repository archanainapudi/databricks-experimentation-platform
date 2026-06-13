# Databricks notebook source
# MAGIC %md
# MAGIC # Gold layer - funnels, experiments, cohorts
# MAGIC
# MAGIC Business-level tables consumed directly by the PM dashboard:
# MAGIC - `gold_power_users` - daily snapshot of "power users" (top decile of
# MAGIC   trailing 7-day activity), for targeting betas
# MAGIC - `gold_funnel_events` - funnel events enriched with experiment variant
# MAGIC   and cohort attributes (one row per event x experiment exposure)
# MAGIC - `gold_funnel_steps_daily` - daily funnel step counts, sliceable by
# MAGIC   experiment / variant / cohort - powers the funnel chart
# MAGIC - `gold_experiment_summary_daily` - daily, cumulative experiment
# MAGIC   conversion & revenue per variant - powers the experiment lift table /
# MAGIC   trend chart

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.window import Window

FUNNEL_STEPS_ORDERED = ["app_open", "view_home", "view_product", "add_to_cart", "begin_checkout", "purchase"]

_step_order_map = F.create_map(
    *[item for i, step in enumerate(FUNNEL_STEPS_ORDERED) for item in (F.lit(step), F.lit(i + 1))]
)

NO_EXPERIMENT = "__no_experiment__"
NO_VARIANT = "__none__"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Power users
# MAGIC
# MAGIC For each calendar day, sum each user's event activity over the trailing
# MAGIC 7 days, then flag the top 10% (by `percentile_approx`) for that day as
# MAGIC `is_power_user`. This produces a daily-refreshed cohort PMs can use to
# MAGIC target beta invites.

# COMMAND ----------


@dlt.table(
    name="gold_power_users",
    comment="Daily snapshot of power users (top decile of trailing 7-day activity) for beta targeting.",
    table_properties={"quality": "gold"},
)
def gold_power_users():
    activity = dlt.read("silver_user_activity_daily")
    users = dlt.read("silver_users")

    activity = activity.withColumn("event_date_int", F.datediff(F.col("event_date"), F.lit("1970-01-01")))

    trailing_window = Window.partitionBy("user_id").orderBy("event_date_int").rangeBetween(-6, 0)
    rolling = activity.withColumn("trailing_7d_events", F.sum("event_count").over(trailing_window))

    daily_threshold = rolling.groupBy("event_date").agg(
        F.expr("percentile_approx(trailing_7d_events, 0.9)").alias("power_user_threshold")
    )

    return (
        rolling.join(daily_threshold, "event_date")
        .withColumn("is_power_user", F.col("trailing_7d_events") >= F.col("power_user_threshold"))
        .join(users, "user_id", "left")
        .select(
            "event_date",
            "user_id",
            "trailing_7d_events",
            "power_user_threshold",
            "is_power_user",
            "country",
            "platform",
            "plan_type",
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Funnel events (enriched)
# MAGIC
# MAGIC Joins each funnel event to every experiment the user is enrolled in
# MAGIC (`left join` -> one row per matching experiment; users not in any
# MAGIC experiment get a single row tagged `__no_experiment__` / `__none__`) and
# MAGIC to that day's power-user flag.

# COMMAND ----------


@dlt.table(
    name="gold_funnel_events",
    comment="Funnel events enriched with experiment exposure (variant) and cohort attributes (country, platform, power user).",
    table_properties={"quality": "gold"},
)
def gold_funnel_events():
    events = dlt.read("silver_events").filter(F.col("event_name").isin(FUNNEL_STEPS_ORDERED))
    assignments = dlt.read("silver_experiment_assignments")
    power_users = dlt.read("gold_power_users").select("user_id", "event_date", "is_power_user")

    return (
        events.join(assignments, "user_id", "left")
        .join(power_users, ["user_id", "event_date"], "left")
        .withColumn("experiment_id", F.coalesce(F.col("experiment_id"), F.lit(NO_EXPERIMENT)))
        .withColumn("experiment_name", F.coalesce(F.col("experiment_name"), F.lit(NO_EXPERIMENT)))
        .withColumn("variant", F.coalesce(F.col("variant"), F.lit(NO_VARIANT)))
        .withColumn("is_power_user", F.coalesce(F.col("is_power_user"), F.lit(False)))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Funnel steps, daily
# MAGIC
# MAGIC Distinct-user and event counts per funnel step, sliced by date,
# MAGIC experiment, variant, country, platform, and power-user flag. The
# MAGIC dashboard's funnel chart aggregates/filters this table.

# COMMAND ----------


@dlt.table(
    name="gold_funnel_steps_daily",
    comment="Daily funnel step counts (distinct users and events) by experiment, variant, and cohort.",
    table_properties={"quality": "gold"},
)
def gold_funnel_steps_daily():
    df = dlt.read("gold_funnel_events")
    return (
        df.withColumn("funnel_step_order", _step_order_map[F.col("event_name")])
        .groupBy(
            "event_date",
            "experiment_id",
            "experiment_name",
            "variant",
            "country",
            "platform",
            "is_power_user",
            "event_name",
            "funnel_step_order",
        )
        .agg(
            F.countDistinct("user_id").alias("users"),
            F.count("*").alias("events"),
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Experiment summary, daily (cumulative)
# MAGIC
# MAGIC For each experiment/variant:
# MAGIC - `total_exposed_users` - total users assigned to that variant
# MAGIC - `active_users` (per day) - distinct users from that variant active that day
# MAGIC - `new_converters` / `cumulative_converters` - users reaching `purchase`
# MAGIC   for the first time on/by that day
# MAGIC - `conversion_rate` = cumulative_converters / total_exposed_users
# MAGIC - `revenue_per_exposed_user` = cumulative revenue / total_exposed_users
# MAGIC
# MAGIC This gives the dashboard both a point-in-time lift table (latest date)
# MAGIC and a trend line over time.

# COMMAND ----------


@dlt.table(
    name="gold_experiment_summary_daily",
    comment="Daily cumulative experiment conversion rate and revenue per variant, for lift analysis and trend charts.",
    table_properties={"quality": "gold"},
)
def gold_experiment_summary_daily():
    assignments = dlt.read("silver_experiment_assignments")
    events = dlt.read("silver_events")

    total_exposed = assignments.groupBy("experiment_id", "experiment_name", "variant").agg(
        F.countDistinct("user_id").alias("total_exposed_users")
    )

    purchases = events.filter(F.col("event_name") == "purchase")
    user_first_purchase = purchases.groupBy("user_id").agg(
        F.min("event_date").alias("first_purchase_date"),
        F.sum("revenue").alias("user_revenue"),
    )

    daily_active = (
        events.join(assignments, "user_id")
        .groupBy("experiment_id", "experiment_name", "variant", "event_date")
        .agg(F.countDistinct("user_id").alias("active_users"))
    )

    daily_new_converters = (
        assignments.join(user_first_purchase, "user_id")
        .groupBy("experiment_id", "experiment_name", "variant", "first_purchase_date")
        .agg(
            F.countDistinct("user_id").alias("new_converters"),
            F.sum("user_revenue").alias("new_converter_revenue"),
        )
        .withColumnRenamed("first_purchase_date", "event_date")
    )

    summary = (
        daily_active.join(
            daily_new_converters,
            ["experiment_id", "experiment_name", "variant", "event_date"],
            "left",
        )
        .fillna(0, subset=["new_converters", "new_converter_revenue"])
        .join(total_exposed, ["experiment_id", "experiment_name", "variant"])
    )

    cumulative_window = Window.partitionBy("experiment_id", "variant").orderBy("event_date")
    return (
        summary.withColumn("cumulative_converters", F.sum("new_converters").over(cumulative_window))
        .withColumn("cumulative_revenue", F.sum("new_converter_revenue").over(cumulative_window))
        .withColumn("conversion_rate", F.col("cumulative_converters") / F.col("total_exposed_users"))
        .withColumn("revenue_per_exposed_user", F.col("cumulative_revenue") / F.col("total_exposed_users"))
    )
