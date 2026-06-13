# Databricks notebook source
# MAGIC %md
# MAGIC # Silver layer - cleaned, deduplicated, validated
# MAGIC
# MAGIC Applies data-quality expectations and produces analysis-ready tables:
# MAGIC - `silver_events` - deduped funnel events, typed, with `event_date` and
# MAGIC   funnel step ordering
# MAGIC - `silver_experiment_assignments` - one row per (experiment, user)
# MAGIC - `silver_users` - deduped user dimension
# MAGIC - `silver_user_activity_daily` - per-user daily activity, used downstream
# MAGIC   to identify power users

# COMMAND ----------

import dlt
from pyspark.sql import functions as F

# Funnel step -> position in the funnel (1 = first step)
FUNNEL_STEP_ORDER = {
    "app_open": 1,
    "view_home": 2,
    "view_product": 3,
    "add_to_cart": 4,
    "begin_checkout": 5,
    "purchase": 6,
}

_step_order_map = F.create_map(
    *[item for kv in FUNNEL_STEP_ORDER.items() for item in (F.lit(kv[0]), F.lit(kv[1]))]
)
_known_steps_sql = ", ".join(repr(step) for step in FUNNEL_STEP_ORDER)

# COMMAND ----------


@dlt.table(
    name="silver_events",
    comment="Deduplicated, typed, validated funnel events with funnel step ordering.",
    table_properties={"quality": "silver"},
)
@dlt.expect_or_drop("valid_user_id", "user_id IS NOT NULL")
@dlt.expect_or_drop("valid_event_name", "event_name IS NOT NULL")
@dlt.expect_or_drop("valid_timestamp", "event_timestamp IS NOT NULL")
@dlt.expect_or_drop("non_negative_revenue", "revenue IS NULL OR revenue >= 0")
@dlt.expect("known_funnel_step", f"event_name IN ({_known_steps_sql})")
def silver_events():
    return (
        dlt.read_stream("bronze_events")
        .dropDuplicates(["event_id"])
        .withColumn("event_date", F.to_date("event_timestamp"))
        .withColumn("funnel_step_order", _step_order_map[F.col("event_name")])
        .select(
            "event_id",
            "user_id",
            "session_id",
            "event_name",
            "funnel_step_order",
            "event_timestamp",
            "event_date",
            "platform",
            "app_version",
            "country",
            "revenue",
        )
    )

# COMMAND ----------


@dlt.table(
    name="silver_experiment_assignments",
    comment="One row per (experiment, user) - which variant each user is exposed to.",
    table_properties={"quality": "silver"},
)
@dlt.expect_or_drop(
    "valid_assignment",
    "user_id IS NOT NULL AND experiment_id IS NOT NULL AND variant IS NOT NULL",
)
def silver_experiment_assignments():
    return (
        dlt.read_stream("bronze_experiment_assignments")
        .dropDuplicates(["experiment_id", "user_id"])
        .select(
            "experiment_id",
            "experiment_name",
            "user_id",
            "variant",
            "assignment_timestamp",
            "status",
        )
    )

# COMMAND ----------


@dlt.table(
    name="silver_users",
    comment="Deduplicated user dimension.",
    table_properties={"quality": "silver"},
)
@dlt.expect_or_drop("valid_user", "user_id IS NOT NULL")
def silver_users():
    return (
        dlt.read_stream("bronze_users")
        .dropDuplicates(["user_id"])
        .select("user_id", "signup_date", "country", "platform", "plan_type")
    )

# COMMAND ----------


@dlt.table(
    name="silver_user_activity_daily",
    comment="Per-user, per-day activity counts - input to the power-user / beta-cohort calculation.",
    table_properties={"quality": "silver"},
)
def silver_user_activity_daily():
    events = dlt.read("silver_events")
    return (
        events.groupBy("user_id", "event_date")
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("session_id").alias("session_count"),
            F.countDistinct("event_name").alias("distinct_event_types"),
            F.max((F.col("event_name") == "purchase").cast("int")).alias("purchased"),
        )
    )
