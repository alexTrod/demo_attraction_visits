# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # 05. Ops — Jobs & Pipeline
# MAGIC
# MAGIC How you'd actually run notebooks 01–04 overnight:
# MAGIC parameters → run audit → retry → job graph.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG DEV;
# MAGIC SELECT current_catalog()

# COMMAND ----------

from datetime import datetime, timezone
import time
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
dbutils.widgets.text("max_attempts", "3")

env = dbutils.widgets.get("env")
max_attempts = int(dbutils.widgets.get("max_attempts"))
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
# MAGIC   attempt INT,
# MAGIC   detail STRING,
# MAGIC   error_message STRING,
# MAGIC   started_at TIMESTAMP,
# MAGIC   finished_at TIMESTAMP
# MAGIC ) USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS ops_alerts (
# MAGIC   alert_id STRING,
# MAGIC   run_id STRING,
# MAGIC   severity STRING,
# MAGIC   check_name STRING,
# MAGIC   detail STRING,
# MAGIC   created_at TIMESTAMP
# MAGIC ) USING DELTA;

# COMMAND ----------

def log_run(
    stage: str,
    status: str,
    attempt: int = 1,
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
            attempt,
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
            StructField("attempt", IntegerType()),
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


def emit_alert(severity: str, check_name: str, detail: str):
    alert_id = f"A-{uuid.uuid4().hex[:10]}"
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    spark.createDataFrame(
        [(alert_id, run_id, severity, check_name, detail, now)],
        "alert_id STRING, run_id STRING, severity STRING, check_name STRING, detail STRING, created_at TIMESTAMP",
    ).write.format("delta").mode("append").saveAsTable("ops_alerts")
    print(f"ALERT [{severity}] {check_name}: {detail}")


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
    emit_alert("ERROR", "preflight_missing_tables", str(missing))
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
# MAGIC ## Retry wrapper
# MAGIC
# MAGIC For transient blips in notebook code. Also set task retries in the Job UI.

# COMMAND ----------

def with_retry(stage: str, fn, attempts: int = None):
    attempts = attempts or max_attempts
    last_err = None
    for attempt in range(1, attempts + 1):
        started = datetime.now(timezone.utc).replace(tzinfo=None)
        try:
            result = fn()
            log_run(stage, "SUCCESS", attempt=attempt, started_at=started)
            return result
        except Exception as e:
            last_err = e
            log_run(
                stage,
                "FAILED",
                attempt=attempt,
                error_message=str(e)[:500],
                started_at=started,
            )
            emit_alert("ERROR", f"retry_{stage}", f"attempt {attempt}/{attempts}: {e}")
            if attempt < attempts:
                sleep_s = 2 ** (attempt - 1)
                print(f"{stage} failed attempt {attempt}; sleep {sleep_s}s")
                time.sleep(sleep_s)
    raise last_err


# demo: fail twice, succeed on third
attempt_box = {"n": 0}


def flaky_optimize():
    attempt_box["n"] += 1
    if attempt_box["n"] < 3:
        raise IOError(f"simulated transient blip #{attempt_box['n']}")
    spark.sql("OPTIMIZE gold_daily_visits ZORDER BY (attraction_id, visit_date)")
    return "optimized"


with_retry("optimize_gold", flaky_optimize)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ops dashboard

# COMMAND ----------

log_run("pipeline", "SUCCESS", detail="all stages ok")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT run_id, env, stage, status, attempt, detail, error_message, started_at, finished_at
# MAGIC FROM ops_pipeline_runs
# MAGIC WHERE run_id = (
# MAGIC   SELECT run_id FROM ops_pipeline_runs ORDER BY started_at DESC LIMIT 1
# MAGIC )
# MAGIC ORDER BY started_at, stage;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT severity, check_name, detail, created_at
# MAGIC FROM ops_alerts
# MAGIC ORDER BY created_at DESC
# MAGIC LIMIT 20;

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
# MAGIC Task params on `ops`: `env`, `run_id={{job.run_id}}`, `max_attempts=3`.
# MAGIC Job UI retries cover cluster/API flakes; the notebook retry covers code-level blips.
# MAGIC
# MAGIC **Takeaways**
# MAGIC - Widgets + `ops_pipeline_runs` = debuggable overnight runs
# MAGIC - Retries + `ops_alerts` = visible failure history
# MAGIC - Multi-task job graph = the real orchestration layer
