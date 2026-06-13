# Databricks notebook source
# MAGIC %md
# MAGIC # Synthetic event & experiment data generator
# MAGIC
# MAGIC Generates a realistic-ish consumer-app dataset and writes it as JSON to the
# MAGIC `experimentation_platform.raw.landing` volume, which stands in for the raw
# MAGIC S3 event bucket. The Lakeflow Declarative Pipeline (DLT) in `pipelines/transformations`
# MAGIC ingests these files with Auto Loader.
# MAGIC
# MAGIC Datasets produced:
# MAGIC - **users** - dimension table (country, platform, plan, activity level)
# MAGIC - **experiment_assignments** - 3 synthetic A/B tests, every user assigned
# MAGIC   control/treatment for each
# MAGIC - **events** - funnel events (`app_open -> view_home -> view_product ->
# MAGIC   add_to_cart -> begin_checkout -> purchase`) per simulated session, with
# MAGIC   per-experiment conversion lift baked in so the dashboard has a real signal
# MAGIC   to show
# MAGIC
# MAGIC ## Usage
# MAGIC - **Backfill** (first run): `num_days=21`, `generate_dimensions=true`
# MAGIC - **Simulate ongoing/near-real-time arrival**: schedule this notebook to run
# MAGIC   every 15-60 min with `num_days=1`, `as_of_date=<today>`,
# MAGIC   `generate_dimensions=false`. Each run appends a new batch of files under a
# MAGIC   unique `batch_<timestamp>` folder so Auto Loader always sees new files.

# COMMAND ----------

dbutils.widgets.text("num_users", "4000")
dbutils.widgets.text("num_days", "21")
dbutils.widgets.text("as_of_date", "")  # blank -> today (UTC)
dbutils.widgets.text("seed", "42")
dbutils.widgets.dropdown("generate_dimensions", "true", ["true", "false"])

# COMMAND ----------

import hashlib
import uuid
from datetime import date, datetime, timedelta

import numpy as np
from pyspark.sql import functions as F

CATALOG = "experimentation_platform"
LANDING_PATH = f"/Volumes/{CATALOG}/raw/landing"

NUM_USERS = int(dbutils.widgets.get("num_users"))
NUM_DAYS = int(dbutils.widgets.get("num_days"))
SEED = int(dbutils.widgets.get("seed"))
GENERATE_DIMENSIONS = dbutils.widgets.get("generate_dimensions") == "true"

_as_of = dbutils.widgets.get("as_of_date").strip()
END_DATE = date.fromisoformat(_as_of) if _as_of else datetime.utcnow().date()
START_DATE = END_DATE - timedelta(days=NUM_DAYS - 1)
BATCH_ID = datetime.utcnow().strftime("%Y%m%dT%H%M%S%f")

rng = np.random.default_rng(SEED + int(END_DATE.strftime("%Y%m%d")))

print(f"Generating data for {START_DATE} .. {END_DATE} "
      f"({NUM_USERS} users, generate_dimensions={GENERATE_DIMENSIONS}, batch={BATCH_ID})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reference data: funnel definition + experiments
# MAGIC
# MAGIC Each experiment "lifts" the conversion probability of one funnel step for
# MAGIC users in the `treatment` variant. The Recommendation Algo experiment also
# MAGIC bumps purchase revenue for treatment users, giving the experiment-summary
# MAGIC table a revenue-per-user delta to show as well.

# COMMAND ----------

FUNNEL_STEPS = ["app_open", "view_home", "view_product", "add_to_cart", "begin_checkout", "purchase"]

# Conditional probability of reaching this step, given the previous step was reached
BASE_STEP_PROB = {
    "view_home": 0.95,
    "view_product": 0.55,
    "add_to_cart": 0.35,
    "begin_checkout": 0.55,
    "purchase": 0.50,
}

EXPERIMENTS = [
    {
        "experiment_id": "exp_onboarding_v2",
        "experiment_name": "Onboarding Flow V2",
        "affected_step": "view_home",
        "lift": 0.05,
    },
    {
        "experiment_id": "exp_reco_algo_v3",
        "experiment_name": "Recommendation Algo V3",
        "affected_step": "view_product",
        "lift": 0.10,
        "revenue_lift": 0.15,
    },
    {
        "experiment_id": "exp_checkout_redesign",
        "experiment_name": "Checkout Redesign V2",
        "affected_step": "purchase",
        "lift": 0.08,
    },
]

COUNTRIES = ["US", "GB", "DE", "BR", "IN", "JP", "CA", "AU"]
COUNTRY_WEIGHTS = [0.30, 0.12, 0.10, 0.10, 0.12, 0.08, 0.10, 0.08]
PLATFORMS = ["ios", "android", "web"]
PLATFORM_WEIGHTS = [0.45, 0.45, 0.10]
PLANS = ["free", "plus", "premium"]
PLAN_WEIGHTS = [0.70, 0.20, 0.10]

ACTIVITY_LEVELS = ["low", "medium", "high"]
ACTIVITY_WEIGHTS = [0.60, 0.30, 0.10]
ACTIVE_PROB = {"low": 0.35, "medium": 0.65, "high": 0.95}
BASE_SESSIONS = {"low": 1, "medium": 1, "high": 2}

REVENUE_RANGE = (15.0, 150.0)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Users & experiment assignments (dimensions)
# MAGIC
# MAGIC Generated once during the backfill run (`generate_dimensions=true`).
# MAGIC `user_variants` is also needed during incremental runs to apply the
# MAGIC correct per-user conversion lift, so it is rebuilt deterministically from
# MAGIC the same seed every run regardless of `generate_dimensions`.

# COMMAND ----------

user_ids = [f"u_{i:07d}" for i in range(NUM_USERS)]

dim_rng = np.random.default_rng(SEED)  # fixed seed so dimensions are stable across runs
signup_offsets = dim_rng.integers(30, 365, size=NUM_USERS)
user_country = dim_rng.choice(COUNTRIES, NUM_USERS, p=COUNTRY_WEIGHTS)
user_platform = dim_rng.choice(PLATFORMS, NUM_USERS, p=PLATFORM_WEIGHTS)
user_plan = dim_rng.choice(PLANS, NUM_USERS, p=PLAN_WEIGHTS)
user_activity = dim_rng.choice(ACTIVITY_LEVELS, NUM_USERS, p=ACTIVITY_WEIGHTS)

users_records = [
    {
        "user_id": user_ids[i],
        "signup_date": (START_DATE - timedelta(days=int(signup_offsets[i]))).isoformat(),
        "country": str(user_country[i]),
        "platform": str(user_platform[i]),
        "plan_type": str(user_plan[i]),
    }
    for i in range(NUM_USERS)
]

# user_id -> {experiment_id: "control" | "treatment"}, deterministic per user/experiment
user_variants = {}
assignment_records = []
for i, u in enumerate(user_ids):
    user_variants[u] = {}
    for exp in EXPERIMENTS:
        # hashlib (not the built-in hash()) so this is stable across processes/runs -
        # built-in str hashing is randomized per-process unless PYTHONHASHSEED is fixed.
        digest = hashlib.md5(f"{SEED}_{u}_{exp['experiment_id']}".encode()).hexdigest()
        variant_rng = np.random.default_rng(int(digest, 16) % (2**32))
        variant = "treatment" if variant_rng.random() < 0.5 else "control"
        user_variants[u][exp["experiment_id"]] = variant
        assignment_records.append({
            "experiment_id": exp["experiment_id"],
            "experiment_name": exp["experiment_name"],
            "user_id": u,
            "variant": variant,
            "assignment_timestamp": datetime.combine(START_DATE, datetime.min.time()).isoformat() + "Z",
            "status": "active",
        })

ACTIVITY_BY_USER = {user_ids[i]: str(user_activity[i]) for i in range(NUM_USERS)}
PLATFORM_BY_USER = {user_ids[i]: str(user_platform[i]) for i in range(NUM_USERS)}
COUNTRY_BY_USER = {user_ids[i]: str(user_country[i]) for i in range(NUM_USERS)}

# COMMAND ----------

if GENERATE_DIMENSIONS:
    users_sdf = spark.createDataFrame(users_records)
    (
        users_sdf.coalesce(1)
        .write.mode("append")
        .json(f"{LANDING_PATH}/users/batch_{BATCH_ID}")
    )

    assignments_sdf = spark.createDataFrame(assignment_records)
    (
        assignments_sdf.coalesce(1)
        .write.mode("append")
        .json(f"{LANDING_PATH}/experiment_assignments/batch_{BATCH_ID}")
    )

    print(f"Wrote {len(users_records)} users and {len(assignment_records)} experiment assignments")
else:
    print("Skipping dimension generation (generate_dimensions=false)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Funnel events
# MAGIC
# MAGIC For each user/day, decide if the user is active (probability depends on
# MAGIC `activity_level`). Active users run 1-3 sessions; each session walks the
# MAGIC funnel step by step, stopping at the first step it doesn't convert on.
# MAGIC Per-experiment lifts are applied to the relevant step's conversion
# MAGIC probability for `treatment` users.

# COMMAND ----------


def step_probability(step: str, user_id: str) -> float:
    p = BASE_STEP_PROB[step]
    for exp in EXPERIMENTS:
        if exp["affected_step"] == step and user_variants[user_id][exp["experiment_id"]] == "treatment":
            p = min(p + exp["lift"], 0.99)
    return p


def purchase_revenue(user_id: str) -> float:
    base = float(rng.uniform(*REVENUE_RANGE))
    for exp in EXPERIMENTS:
        if exp.get("revenue_lift") and user_variants[user_id][exp["experiment_id"]] == "treatment":
            base *= (1 + exp["revenue_lift"])
    return round(base, 2)


events = []
event_counter = 0

for day_offset in range(NUM_DAYS):
    cur_date = START_DATE + timedelta(days=day_offset)
    day_start = datetime.combine(cur_date, datetime.min.time())

    for u in user_ids:
        activity = ACTIVITY_BY_USER[u]
        if rng.random() > ACTIVE_PROB[activity]:
            continue

        n_sessions = BASE_SESSIONS[activity]
        if activity == "high" and rng.random() < 0.30:
            n_sessions += 1

        for _ in range(n_sessions):
            session_id = str(uuid.uuid4())
            session_start = day_start + timedelta(seconds=int(rng.integers(0, 86400)))

            reached_steps = ["app_open"]
            for step in FUNNEL_STEPS[1:]:
                if rng.random() < step_probability(step, u):
                    reached_steps.append(step)
                else:
                    break

            for i, step in enumerate(reached_steps):
                event_counter += 1
                events.append({
                    "event_id": f"e_{event_counter:09d}_{BATCH_ID}",
                    "user_id": u,
                    "session_id": session_id,
                    "event_name": step,
                    "event_timestamp": (session_start + timedelta(seconds=i * 15)).isoformat() + "Z",
                    "platform": PLATFORM_BY_USER[u],
                    "app_version": "4.12.0",
                    "country": COUNTRY_BY_USER[u],
                    "revenue": purchase_revenue(u) if step == "purchase" else None,
                    "properties": "{}",
                })

print(f"Generated {len(events)} events across {NUM_DAYS} day(s)")

# COMMAND ----------

events_sdf = (
    spark.createDataFrame(events)
    .withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
    .withColumn("event_date", F.to_date("event_timestamp"))
)

event_dates = [row["event_date"] for row in events_sdf.select("event_date").distinct().collect()]

for d in event_dates:
    (
        events_sdf.filter(F.col("event_date") == d)
        .drop("event_date")
        .coalesce(1)
        .write.mode("append")
        .json(f"{LANDING_PATH}/events/date={d}/batch_{BATCH_ID}")
    )

print(f"Wrote events for {len(event_dates)} date(s) to {LANDING_PATH}/events/date=.../batch_{BATCH_ID}")

# COMMAND ----------

# MAGIC %md ## Sanity check

# COMMAND ----------

display(events_sdf.groupBy("event_date", "event_name").count().orderBy("event_date", "event_name"))
