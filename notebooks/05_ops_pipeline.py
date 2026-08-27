# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # 05. Ops — Jobs & Pipeline
# MAGIC
# MAGIC How you'd actually run notebooks 01–04 overnight:
# MAGIC parameters → run audit → job graph.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG DEV;
# MAGIC SELECT current_catalog()

# COMMAND ----------

from datetime import datetime, timezone
import uuid

from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("run_id", "")

env = dbutils.widgets.get("env")
run_id = dbutils.widgets.get("run_id") or f"manual-{uuid.uuid4().hex[:8]}"

schema = "tourism_demo"
spark.sql(f"USE SCHEMA {schema}")

print(f"env={env} run_id={run_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run audit
# MAGIC
# MAGIC One row per stage. On-call asks "did last night finish?" — this is the answer.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS ops_pipeline_runs (
# MAGIC   run_id STRING,
# MAGIC   env STRING,
# MAGIC   stage STRING,
# MAGIC   status STRING,
# MAGIC   detail STRING,
# MAGIC   error_message STRING,
# MAGIC   started_at TIMESTAMP,
# MAGIC   finished_at TIMESTAMP
# MAGIC ) USING DELTA;

# COMMAND ----------

def log_run(
    stage: str,
    status: str,
    detail: str = None,
    error_message: str = None,
    started_at: datetime = None,
):
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    row = [
        (
            run_id,
            env,
            stage,
            status,
            detail,
            error_message,
            started_at or now,
            now if status in ("SUCCESS", "FAILED", "SKIPPED") else None,
        )
    ]
    schema_log = StructType(
        [
            StructField("run_id", StringType()),
            StructField("env", StringType()),
            StructField("stage", StringType()),
            StructField("status", StringType()),
            StructField("detail", StringType()),
            StructField("error_message", StringType()),
            StructField("started_at", TimestampType()),
            StructField("finished_at", TimestampType()),
        ]
    )
    (
        spark.createDataFrame(row, schema_log)
        .write.format("delta")
        .mode("append")
        .saveAsTable("ops_pipeline_runs")
    )


log_run("pipeline", "RUNNING")
print(f"started run_id={run_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preflight — tables from 01–04 exist

# COMMAND ----------

stage_started = datetime.now(timezone.utc).replace(tzinfo=None)
required = [
    "bronze_visits",
    "silver_visits",
    "silver_attractions",
    "silver_reviews",
    "gold_daily_visits",
    "gold_attraction_scorecard",
]
missing = [t for t in required if not spark.catalog.tableExists(t)]

if missing:
    log_run(
        "preflight",
        "FAILED",
        detail=f"missing={missing}",
        error_message="run notebooks 01-04 first",
        started_at=stage_started,
    )
    log_run("pipeline", "FAILED", error_message="preflight failed")
    raise Exception(f"Missing tables: {missing}. Run notebooks 01–04 first.")

log_run("preflight", "SUCCESS", detail=f"ok={required}", started_at=stage_started)
print("preflight ok")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ops dashboard

# COMMAND ----------

log_run("pipeline", "SUCCESS", detail="all stages ok")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT run_id, env, stage, status, detail, error_message, started_at, finished_at
# MAGIC FROM ops_pipeline_runs
# MAGIC WHERE run_id = (
# MAGIC   SELECT run_id FROM ops_pipeline_runs ORDER BY started_at DESC LIMIT 1
# MAGIC )
# MAGIC ORDER BY started_at, stage;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- last 10 pipeline outcomes
# MAGIC SELECT run_id, env, status, finished_at
# MAGIC FROM ops_pipeline_runs
# MAGIC WHERE stage = 'pipeline'
# MAGIC   AND status IN ('SUCCESS', 'FAILED')
# MAGIC ORDER BY finished_at DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Wire into a Job
# MAGIC
# MAGIC Import `jobs/tourism_etl_job.json` (or rebuild in the UI):
# MAGIC
# MAGIC | Task | Notebook | Depends on |
# MAGIC |---|---|---|
# MAGIC | bronze | 01_bronze_ingest | — |
# MAGIC | silver | 02_silver_transform | bronze |
# MAGIC | gold | 03_gold_aggregations | silver |
# MAGIC | quality | 04_quality_checks_and_delta_magic | gold |
# MAGIC | ops | 05_ops_pipeline | quality |
# MAGIC
# MAGIC Task params on `ops`: `env`, `run_id={{job.run_id}}`.
# MAGIC
# MAGIC **Takeaways**
# MAGIC - Widgets + `ops_pipeline_runs` = debuggable overnight runs
# MAGIC - Multi-task job graph = the real orchestration layer
