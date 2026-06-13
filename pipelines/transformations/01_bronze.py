# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze layer - raw ingestion (Auto Loader)
# MAGIC
# MAGIC Streaming tables that incrementally ingest the JSON files written by the
# MAGIC synthetic data generator (or, in production, by the real event-collection
# MAGIC pipeline) from `/Volumes/experimentation_platform/raw/landing/...`.
# MAGIC
# MAGIC Auto Loader (`cloudFiles`) tracks which files have already been processed,
# MAGIC so each pipeline update only reads new files - this is what gives the
# MAGIC platform its near-real-time refresh characteristics.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

LANDING_PATH = "/Volumes/experimentation_platform/raw/landing"

# COMMAND ----------

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("user_id", StringType()),
    StructField("session_id", StringType()),
    StructField("event_name", StringType()),
    StructField("event_timestamp", TimestampType()),
    StructField("platform", StringType()),
    StructField("app_version", StringType()),
    StructField("country", StringType()),
    StructField("revenue", DoubleType()),
    StructField("properties", StringType()),
])


@dlt.table(
    name="bronze_events",
    comment="Raw clickstream/funnel events, ingested incrementally via Auto Loader from the raw landing zone.",
    table_properties={"quality": "bronze"},
)
def bronze_events():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{LANDING_PATH}/_schemas/events")
        .schema(EVENT_SCHEMA)
        .load(f"{LANDING_PATH}/events")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )

# COMMAND ----------

ASSIGNMENT_SCHEMA = StructType([
    StructField("experiment_id", StringType()),
    StructField("experiment_name", StringType()),
    StructField("user_id", StringType()),
    StructField("variant", StringType()),
    StructField("assignment_timestamp", TimestampType()),
    StructField("status", StringType()),
])


@dlt.table(
    name="bronze_experiment_assignments",
    comment="Raw experiment exposure/assignment log - which variant each user was assigned to for each experiment.",
    table_properties={"quality": "bronze"},
)
def bronze_experiment_assignments():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{LANDING_PATH}/_schemas/experiment_assignments")
        .schema(ASSIGNMENT_SCHEMA)
        .load(f"{LANDING_PATH}/experiment_assignments")
        .withColumn("_ingested_at", F.current_timestamp())
    )

# COMMAND ----------

USER_SCHEMA = StructType([
    StructField("user_id", StringType()),
    StructField("signup_date", DateType()),
    StructField("country", StringType()),
    StructField("platform", StringType()),
    StructField("plan_type", StringType()),
])


@dlt.table(
    name="bronze_users",
    comment="Raw user dimension snapshot.",
    table_properties={"quality": "bronze"},
)
def bronze_users():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{LANDING_PATH}/_schemas/users")
        .schema(USER_SCHEMA)
        .load(f"{LANDING_PATH}/users")
        .withColumn("_ingested_at", F.current_timestamp())
    )
