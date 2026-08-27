# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Ops: Incremental Loads, Gates & Jobs
# MAGIC
# MAGIC Production patterns on top of the medallion tables:
# MAGIC parameters → run audit → incremental MERGE → SCD2 → constraints → DQ gate → retry.
# MAGIC
# MAGIC **Depends on:** notebooks 01–04 already run (`tourism_demo` silver/gold present).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup — job parameters
# MAGIC
# MAGIC Widgets mirror what a Databricks Job would pass (`{{job.run_id}}`, task params).

# COMMAND ----------

from datetime import datetime, timezone
import time
import uuid

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("process_date", "2025-01-01")
dbutils.widgets.text("fail_on_dq", "true")
dbutils.widgets.text("run_id", "")
dbutils.widgets.text("max_attempts", "3")

env = dbutils.widgets.get("env")
process_date = dbutils.widgets.get("process_date")
fail_on_dq = dbutils.widgets.get("fail_on_dq").lower() == "true"
max_attempts = int(dbutils.widgets.get("max_attempts"))
run_id = dbutils.widgets.get("run_id") or f"manual-{uuid.uuid4().hex[:8]}"

catalog_db = "tourism_demo"
spark.sql(f"USE {catalog_db}")

print(f"env={env} run_id={run_id} process_date={process_date} fail_on_dq={fail_on_dq}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run audit table
# MAGIC
# MAGIC Every pipeline run gets a row. Jobs, on-call, and "did last night finish?" all query this.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS ops_pipeline_runs (
# MAGIC   run_id STRING,
# MAGIC   env STRING,
# MAGIC   process_date DATE,
# MAGIC   stage STRING,
# MAGIC   status STRING,
# MAGIC   attempt INT,
# MAGIC   rows_in INT,
# MAGIC   rows_out INT,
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
    rows_in: int = None,
    rows_out: int = None,
    error_message: str = None,
    started_at: datetime = None,
):
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    row = [
        (
            run_id,
            env,
            process_date,
            stage,
            status,
            attempt,
            rows_in,
            rows_out,
            error_message,
            started_at or now,
            now if status in ("SUCCESS", "FAILED", "SKIPPED") else None,
        )
    ]
    schema = StructType(
        [
            StructField("run_id", StringType()),
            StructField("env", StringType()),
            StructField("process_date", StringType()),
            StructField("stage", StringType()),
            StructField("status", StringType()),
            StructField("attempt", IntegerType()),
            StructField("rows_in", IntegerType()),
            StructField("rows_out", IntegerType()),
            StructField("error_message", StringType()),
            StructField("started_at", TimestampType()),
            StructField("finished_at", TimestampType()),
        ]
    )
    (
        spark.createDataFrame(row, schema)
        .withColumn("process_date", F.to_date("process_date"))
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


log_run("pipeline", "RUNNING", attempt=1)
print(f"Logged start for run_id={run_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Incremental batch — late / next-day visits
# MAGIC
# MAGIC Simulate an overnight extract for `process_date`. In prod this would be a landing-zone file; here we synthesize from attraction capacity so the demo stays self-contained.

# COMMAND ----------

stage_started = datetime.now(timezone.utc).replace(tzinfo=None)

attrs = spark.table("silver_attractions").collect()
batch_rows = []
vid = 900000
visitor_cycle = ["local", "international", "group"]
for i, a in enumerate(attrs):
    # ~40–80 visits per attraction for the new day
    n = 40 + (i * 4)
    for j in range(n):
        vid += 1
        vt = visitor_cycle[j % 3]
        price = None if j % 33 == 0 else round(12.0 + (i * 3.5) + (j % 5), 2)
        batch_rows.append(
            (
                f"V{vid:06d}",
                a["attraction_id"],
                process_date,
                vt,
                60 + (j % 120),
                price,
                ["sunny", "cloudy", "rainy", None][j % 4],
            )
        )

batch_schema = StructType(
    [
        StructField("visit_id", StringType()),
        StructField("attraction_id", StringType()),
        StructField("visit_date", StringType()),
        StructField("visitor_type", StringType()),
        StructField("duration_minutes", IntegerType()),
        StructField("ticket_price_eur", DecimalType(10, 2)),
        StructField("weather_condition", StringType()),
    ]
)

incremental_visits = (
    spark.createDataFrame(batch_rows, batch_schema)
    .withColumn("visit_date", F.to_date("visit_date"))
    .withColumn("ingested_at", F.current_timestamp())
)

incremental_visits.createOrReplaceTempView("stg_visits_incremental")
rows_in = incremental_visits.count()
print(f"Incremental batch rows: {rows_in}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Land incremental into a dated bronze landing table (append-only)
# MAGIC CREATE TABLE IF NOT EXISTS bronze_visits_incremental (
# MAGIC   visit_id STRING,
# MAGIC   attraction_id STRING,
# MAGIC   visit_date DATE,
# MAGIC   visitor_type STRING,
# MAGIC   duration_minutes INT,
# MAGIC   ticket_price_eur DECIMAL(10,2),
# MAGIC   weather_condition STRING,
# MAGIC   ingested_at TIMESTAMP,
# MAGIC   process_date DATE,
# MAGIC   run_id STRING
# MAGIC ) USING DELTA;

# COMMAND ----------

(
    incremental_visits.withColumn("process_date", F.lit(process_date).cast("date"))
    .withColumn("run_id", F.lit(run_id))
    .write.format("delta")
    .mode("append")
    .saveAsTable("bronze_visits_incremental")
)

log_run(
    "bronze_incremental",
    "SUCCESS",
    rows_in=rows_in,
    rows_out=rows_in,
    started_at=stage_started,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## MERGE into silver — idempotent upsert
# MAGIC
# MAGIC Re-running the same `process_date` must not double-count. `MERGE` on `visit_id` is the usual pattern.

# COMMAND ----------

stage_started = datetime.now(timezone.utc).replace(tzinfo=None)
silver_before = spark.table("silver_visits").count()

spark.sql(
    f"""
    MERGE INTO silver_visits AS t
    USING (
      SELECT
        visit_id,
        attraction_id,
        visit_date,
        visitor_type,
        duration_minutes,
        ticket_price_eur,
        weather_condition,
        ingested_at
      FROM stg_visits_incremental
      WHERE duration_minutes BETWEEN 5 AND 600
        AND visitor_type IN ('local', 'international', 'group')
    ) AS s
    ON t.visit_id = s.visit_id
    WHEN MATCHED THEN UPDATE SET
      t.attraction_id = s.attraction_id,
      t.visit_date = s.visit_date,
      t.visitor_type = s.visitor_type,
      t.duration_minutes = s.duration_minutes,
      t.ticket_price_eur = s.ticket_price_eur,
      t.weather_condition = s.weather_condition,
      t.ingested_at = s.ingested_at
    WHEN NOT MATCHED THEN INSERT (
      visit_id, attraction_id, visit_date, visitor_type,
      duration_minutes, ticket_price_eur, weather_condition, ingested_at
    ) VALUES (
      s.visit_id, s.attraction_id, s.visit_date, s.visitor_type,
      s.duration_minutes, s.ticket_price_eur, s.weather_condition, s.ingested_at
    )
    """
)

silver_after = spark.table("silver_visits").count()
rows_added = silver_after - silver_before
print(f"silver_visits {silver_before} → {silver_after} (+{rows_added})")

log_run(
    "silver_merge",
    "SUCCESS",
    rows_in=rows_in,
    rows_out=rows_added,
    started_at=stage_started,
)

# COMMAND ----------

# Re-run the same MERGE — row count should not climb again
silver_mid = spark.table("silver_visits").count()
spark.sql(
    """
    MERGE INTO silver_visits AS t
    USING (
      SELECT
        visit_id,
        attraction_id,
        visit_date,
        visitor_type,
        duration_minutes,
        ticket_price_eur,
        weather_condition,
        ingested_at
      FROM stg_visits_incremental
      WHERE duration_minutes BETWEEN 5 AND 600
        AND visitor_type IN ('local', 'international', 'group')
    ) AS s
    ON t.visit_id = s.visit_id
    WHEN MATCHED THEN UPDATE SET
      t.attraction_id = s.attraction_id,
      t.visit_date = s.visit_date,
      t.visitor_type = s.visitor_type,
      t.duration_minutes = s.duration_minutes,
      t.ticket_price_eur = s.ticket_price_eur,
      t.weather_condition = s.weather_condition,
      t.ingested_at = s.ingested_at
    WHEN NOT MATCHED THEN INSERT (
      visit_id, attraction_id, visit_date, visitor_type,
      duration_minutes, ticket_price_eur, weather_condition, ingested_at
    ) VALUES (
      s.visit_id, s.attraction_id, s.visit_date, s.visitor_type,
      s.duration_minutes, s.ticket_price_eur, s.weather_condition, s.ingested_at
    )
    """
)
silver_idempotent = spark.table("silver_visits").count()
print(
    f"Idempotent re-MERGE: {silver_mid} → {silver_idempotent} (delta={silver_idempotent - silver_mid})"
)
assert silver_idempotent == silver_mid, "MERGE was not idempotent"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Refresh gold for the process date
# MAGIC
# MAGIC Delete+insert for one day beats full rebuild when facts are large.

# COMMAND ----------

stage_started = datetime.now(timezone.utc).replace(tzinfo=None)

spark.sql(
    f"""
    DELETE FROM gold_daily_visits
    WHERE visit_date = DATE('{process_date}')
    """
)

spark.sql(
    f"""
    INSERT INTO gold_daily_visits
    SELECT
      v.visit_date,
      v.attraction_id,
      a.name AS attraction_name,
      a.attraction_type,
      a.location,
      a.capacity,
      v.visitor_type,
      COUNT(*) AS visit_count,
      ROUND(SUM(COALESCE(v.ticket_price_eur, 0)), 2) AS revenue_eur,
      ROUND(AVG(v.duration_minutes), 1) AS avg_duration_minutes,
      ROUND(AVG(v.ticket_price_eur), 2) AS avg_ticket_price_eur,
      ROUND(100.0 * COUNT(*) / a.capacity, 2) AS occupancy_pct
    FROM silver_visits v
    INNER JOIN silver_attractions a ON v.attraction_id = a.attraction_id
    WHERE v.visit_date = DATE('{process_date}')
    GROUP BY
      v.visit_date,
      v.attraction_id,
      a.name,
      a.attraction_type,
      a.location,
      a.capacity,
      v.visitor_type
    """
)

# Scorecard is small — full rebuild is fine and keeps numbers consistent
spark.sql(
    """
    CREATE OR REPLACE TABLE gold_attraction_scorecard AS
    WITH visit_stats AS (
      SELECT
        attraction_id,
        COUNT(*) AS total_visits,
        ROUND(SUM(COALESCE(ticket_price_eur, 0)), 2) AS total_revenue_eur,
        ROUND(AVG(duration_minutes), 1) AS avg_duration_minutes,
        SUM(CASE WHEN visitor_type = 'international' THEN 1 ELSE 0 END) AS international_visits,
        SUM(CASE WHEN visitor_type = 'local' THEN 1 ELSE 0 END) AS local_visits,
        SUM(CASE WHEN visitor_type = 'group' THEN 1 ELSE 0 END) AS group_visits
      FROM silver_visits
      GROUP BY attraction_id
    ),
    review_stats AS (
      SELECT
        v.attraction_id,
        COUNT(r.review_id) AS review_count,
        ROUND(AVG(r.rating), 2) AS avg_rating,
        SUM(CASE WHEN r.rating <= 2 THEN 1 ELSE 0 END) AS low_ratings
      FROM silver_reviews r
      INNER JOIN silver_visits v ON r.visit_id = v.visit_id
      GROUP BY v.attraction_id
    )
    SELECT
      a.attraction_id,
      a.name AS attraction_name,
      a.attraction_type,
      a.location,
      a.capacity,
      vs.total_visits,
      vs.total_revenue_eur,
      vs.avg_duration_minutes,
      vs.international_visits,
      vs.local_visits,
      vs.group_visits,
      COALESCE(rs.review_count, 0) AS review_count,
      rs.avg_rating,
      COALESCE(rs.low_ratings, 0) AS low_ratings,
      ROUND(vs.total_revenue_eur / NULLIF(vs.total_visits, 0), 2) AS revenue_per_visit
    FROM silver_attractions a
    LEFT JOIN visit_stats vs ON a.attraction_id = vs.attraction_id
    LEFT JOIN review_stats rs ON a.attraction_id = rs.attraction_id
    """
)

gold_day_rows = spark.sql(
    f"SELECT COUNT(*) AS c FROM gold_daily_visits WHERE visit_date = DATE('{process_date}')"
).collect()[0]["c"]
print(f"gold_daily_visits rows for {process_date}: {gold_day_rows}")

log_run(
    "gold_refresh",
    "SUCCESS",
    rows_out=gold_day_rows,
    started_at=stage_started,
)

# COMMAND ----------

spark.sql(
    f"""
    SELECT attraction_name, visitor_type, visit_count, revenue_eur, occupancy_pct
    FROM gold_daily_visits
    WHERE visit_date = DATE('{process_date}')
    ORDER BY revenue_eur DESC
    LIMIT 15
    """
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2 — attraction capacity change
# MAGIC
# MAGIC Capacity isn't static. Keep history instead of overwriting `silver_attractions`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS silver_attractions_scd2 (
# MAGIC   attraction_id STRING,
# MAGIC   name STRING,
# MAGIC   location STRING,
# MAGIC   attraction_type STRING,
# MAGIC   capacity INT,
# MAGIC   opening_date DATE,
# MAGIC   effective_from DATE,
# MAGIC   effective_to DATE,
# MAGIC   is_current BOOLEAN
# MAGIC ) USING DELTA;

# COMMAND ----------

# Seed once from silver_attractions if empty
scd_count = spark.table("silver_attractions_scd2").count()
if scd_count == 0:
    spark.sql(
        """
        INSERT INTO silver_attractions_scd2
        SELECT
          attraction_id,
          name,
          location,
          attraction_type,
          capacity,
          opening_date,
          DATE('2024-01-01') AS effective_from,
          DATE('9999-12-31') AS effective_to,
          TRUE AS is_current
        FROM silver_attractions
        """
    )
    print("Seeded silver_attractions_scd2 from silver_attractions")
else:
    print(f"silver_attractions_scd2 already has {scd_count} rows")

# COMMAND ----------

# Business event: Efteling expands by +5000 on process_date (skip if already applied)
new_capacity = spark.sql(
    """
    SELECT capacity + 5000 AS capacity
    FROM silver_attractions
    WHERE attraction_id = 'ATTR001'
    """
).collect()[0]["capacity"]

already_current = spark.sql(
    f"""
    SELECT COUNT(*) AS c
    FROM silver_attractions_scd2
    WHERE attraction_id = 'ATTR001'
      AND is_current = TRUE
      AND capacity = {new_capacity}
    """
).collect()[0]["c"]

if already_current:
    print(f"SCD2 already at capacity={new_capacity}; skipping change event")
else:
    spark.sql(
        f"""
        UPDATE silver_attractions_scd2
        SET effective_to = DATE_SUB(DATE('{process_date}'), 1),
            is_current = FALSE
        WHERE attraction_id = 'ATTR001'
          AND is_current = TRUE
        """
    )
    spark.sql(
        f"""
        INSERT INTO silver_attractions_scd2
        SELECT
          attraction_id,
          name,
          location,
          attraction_type,
          {new_capacity} AS capacity,
          opening_date,
          DATE('{process_date}') AS effective_from,
          DATE('9999-12-31') AS effective_to,
          TRUE AS is_current
        FROM silver_attractions
        WHERE attraction_id = 'ATTR001'
        """
    )
    print(f"SCD2 applied: ATTR001 capacity → {new_capacity} effective {process_date}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Efteling history: old capacity closed out, new row current
# MAGIC SELECT attraction_id, name, capacity, effective_from, effective_to, is_current
# MAGIC FROM silver_attractions_scd2
# MAGIC WHERE attraction_id = 'ATTR001'
# MAGIC ORDER BY effective_from;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta constraints
# MAGIC
# MAGIC Catch bad writes at the table, not only in notebook asserts.

# COMMAND ----------

# Constraints may already exist from a prior run — ignore "already exists" style errors
constraint_stmts = [
    "ALTER TABLE silver_visits ADD CONSTRAINT visit_duration_range CHECK (duration_minutes BETWEEN 5 AND 600)",
    "ALTER TABLE silver_visits ADD CONSTRAINT visit_type_allowed CHECK (visitor_type IN ('local', 'international', 'group'))",
    "ALTER TABLE silver_reviews ADD CONSTRAINT review_rating_range CHECK (rating BETWEEN 1 AND 5)",
]

for stmt in constraint_stmts:
    try:
        spark.sql(stmt)
        print(f"OK: {stmt}")
    except Exception as e:
        msg = str(e).lower()
        if "already" in msg or "exists" in msg or "constraint" in msg:
            print(f"skip (exists): {stmt}")
        else:
            # Community / older DBR: constraints may be unsupported — don't kill the demo
            print(f"skip (runtime): {e}")
            emit_alert("WARN", "constraint_apply", str(e)[:200])

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TBLPROPERTIES silver_visits;

# COMMAND ----------

# MAGIC %md
# MAGIC ## DQ gate — fail the job on hard errors
# MAGIC
# MAGIC Soft alerts go to `ops_alerts`. Hard failures raise so the Databricks Job task turns red.

# COMMAND ----------

stage_started = datetime.now(timezone.utc).replace(tzinfo=None)
gate_checks = []


def gate(name: str, ok: bool, detail: str, hard: bool = True):
    status = "PASS" if ok else "FAIL"
    gate_checks.append(
        {"check": name, "status": status, "detail": detail, "hard": hard}
    )
    print(f"[{status}] {name}: {detail}")
    if not ok:
        emit_alert("ERROR" if hard else "WARN", name, detail)


day_visits = spark.sql(
    f"SELECT COUNT(*) AS c FROM silver_visits WHERE visit_date = DATE('{process_date}')"
).collect()[0]["c"]
gate("incremental_day_has_rows", day_visits > 0, f"rows={day_visits}")

dupes = spark.sql(
    f"""
    SELECT COUNT(*) AS c FROM (
      SELECT visit_id FROM silver_visits
      WHERE visit_date = DATE('{process_date}')
      GROUP BY visit_id HAVING COUNT(*) > 1
    )
    """
).collect()[0]["c"]
gate("no_duplicate_visit_ids", dupes == 0, f"dupes={dupes}")

unmapped = spark.sql(
    f"""
    SELECT COUNT(*) AS c FROM silver_visits
    WHERE visit_date = DATE('{process_date}')
      AND visitor_type NOT IN ('local', 'international', 'group')
    """
).collect()[0]["c"]
gate("visitor_type_domain", unmapped == 0, f"bad_enums={unmapped}")

# Soft: revenue presence
null_price_pct = spark.sql(
    f"""
    SELECT ROUND(100.0 * SUM(CASE WHEN ticket_price_eur IS NULL THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct
    FROM silver_visits
    WHERE visit_date = DATE('{process_date}')
    """
).collect()[0]["pct"]
gate(
    "null_price_pct_under_10",
    null_price_pct is not None and float(null_price_pct) < 10.0,
    f"null_price_pct={null_price_pct}",
    hard=False,
)

hard_failures = [c for c in gate_checks if c["status"] == "FAIL" and c["hard"]]
soft_failures = [c for c in gate_checks if c["status"] == "FAIL" and not c["hard"]]

spark.createDataFrame(
    [(c["check"], c["status"], c["detail"], c["hard"]) for c in gate_checks],
    "check STRING, status STRING, detail STRING, hard BOOLEAN",
).createOrReplaceTempView("ops_dq_gate_results")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM ops_dq_gate_results ORDER BY hard DESC, status, check;

# COMMAND ----------

if hard_failures and fail_on_dq:
    log_run(
        "dq_gate",
        "FAILED",
        error_message=str(hard_failures),
        started_at=stage_started,
    )
    log_run("pipeline", "FAILED", error_message=f"{len(hard_failures)} hard DQ failures")
    raise Exception(
        f"DQ gate failed for run_id={run_id}: {[c['check'] for c in hard_failures]}"
    )

log_run(
    "dq_gate",
    "SUCCESS",
    rows_out=len(gate_checks),
    started_at=stage_started,
)
if soft_failures:
    print(f"Soft DQ warnings: {[c['check'] for c in soft_failures]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Retry wrapper
# MAGIC
# MAGIC Cheap pattern for transient I/O blips. Real jobs also set task retry in the Job UI.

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
                print(f"{stage} failed attempt {attempt}; sleeping {sleep_s}s")
                time.sleep(sleep_s)
    raise last_err


# Demo: first two calls fail, third succeeds
attempt_box = {"n": 0}


def flaky_optimize():
    attempt_box["n"] += 1
    if attempt_box["n"] < 3:
        raise IOError(f"simulated transient metastore blip #{attempt_box['n']}")
    spark.sql("OPTIMIZE gold_daily_visits ZORDER BY (attraction_id, visit_date)")
    return "optimized"


with_retry("optimize_gold", flaky_optimize)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ops dashboard

# COMMAND ----------

log_run("pipeline", "SUCCESS")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT run_id, env, process_date, stage, status, attempt, rows_in, rows_out, error_message, started_at, finished_at
# MAGIC FROM ops_pipeline_runs
# MAGIC WHERE run_id = (SELECT run_id FROM ops_pipeline_runs ORDER BY started_at DESC LIMIT 1)
# MAGIC ORDER BY started_at, stage;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT severity, check_name, detail, created_at
# MAGIC FROM ops_alerts
# MAGIC ORDER BY created_at DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Last 10 pipeline outcomes (one row per run_id)
# MAGIC SELECT run_id, env, process_date, status, finished_at
# MAGIC FROM (
# MAGIC   SELECT *
# MAGIC   FROM ops_pipeline_runs
# MAGIC   WHERE stage = 'pipeline'
# MAGIC     AND status IN ('SUCCESS', 'FAILED')
# MAGIC )
# MAGIC ORDER BY finished_at DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Wire this into a Job
# MAGIC
# MAGIC Import `jobs/tourism_etl_job.json` (or recreate in the UI):
# MAGIC
# MAGIC | Task | Notebook | Depends on |
# MAGIC |---|---|---|
# MAGIC | bronze | 01_bronze_ingest | — |
# MAGIC | silver | 02_silver_transform | bronze |
# MAGIC | gold | 03_gold_aggregations | silver |
# MAGIC | quality | 04_quality_checks_and_delta_magic | gold |
# MAGIC | ops_incremental | 05_ops_incremental_jobs | quality |
# MAGIC
# MAGIC Pass `env`, `process_date`, `run_id={{job.run_id}}`, `fail_on_dq=true` as task parameters.
# MAGIC Set task retries (2–3) on `ops_incremental` for real transient failures; the notebook retry covers code-level blips.
# MAGIC
# MAGIC ## Takeaways
# MAGIC
# MAGIC - Parameters + `ops_pipeline_runs` = debuggable overnight jobs.
# MAGIC - `MERGE` + delete/insert by day = incremental without full reloads.
# MAGIC - SCD2 keeps capacity history queryable.
# MAGIC - Hard DQ gate fails the task; soft issues become `ops_alerts`.
