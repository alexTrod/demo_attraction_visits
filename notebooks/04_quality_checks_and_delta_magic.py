# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Quality Checks & Delta Features
# MAGIC
# MAGIC Validate the pipeline, then use Delta time travel and `EXPLAIN` — the parts that usually sell the platform in a room full of DEs.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

catalog_db = "tourism_demo"
spark.sql(f"USE {catalog_db}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data quality assertions
# MAGIC
# MAGIC Fail loud on invariants. Soft warnings for freshness / distribution drift.

# COMMAND ----------

checks = []


def check(name: str, ok: bool, detail: str):
    status = "PASS" if ok else "FAIL"
    checks.append({"check": name, "status": status, "detail": detail})
    print(f"[{status}] {name}: {detail}")


bronze_visits = spark.table("bronze_visits").count()
silver_visits = spark.table("silver_visits").count()
silver_distinct = spark.table("silver_visits").select("visit_id").distinct().count()
gold_scorecard = spark.table("gold_attraction_scorecard").count()
attractions = spark.table("silver_attractions").count()

# Row count relationships
check(
    "silver_lte_bronze_visits",
    silver_visits <= bronze_visits,
    f"silver={silver_visits}, bronze={bronze_visits}",
)
check(
    "silver_visit_id_unique",
    silver_visits == silver_distinct,
    f"rows={silver_visits}, distinct_ids={silver_distinct}",
)
check(
    "scorecard_covers_all_attractions",
    gold_scorecard == attractions,
    f"scorecard={gold_scorecard}, attractions={attractions}",
)

# Domain checks
bad_ratings = spark.table("silver_reviews").filter(
    (F.col("rating") < 1) | (F.col("rating") > 5)
).count()
check("review_ratings_1_to_5", bad_ratings == 0, f"out_of_range={bad_ratings}")

bad_duration = spark.table("silver_visits").filter(
    (F.col("duration_minutes") < 5) | (F.col("duration_minutes") > 600)
).count()
check("visit_duration_in_range", bad_duration == 0, f"outliers_left={bad_duration}")

orphan_reviews = spark.sql(
    """
    SELECT COUNT(*) AS cnt
    FROM silver_reviews r
    LEFT ANTI JOIN silver_visits v ON r.visit_id = v.visit_id
    """
).collect()[0]["cnt"]
# Reviews can outlive dropped outlier visits — warn, don't fail the pipeline
check(
    "orphan_reviews_under_5pct",
    orphan_reviews < spark.table("silver_reviews").count() * 0.05,
    f"orphan_reviews={orphan_reviews}",
)

# Freshness: silver should cover calendar 2024
bounds = spark.sql(
    "SELECT MIN(visit_date) AS min_d, MAX(visit_date) AS max_d FROM silver_visits"
).collect()[0]
check(
    "visit_date_span_2024",
    str(bounds["min_d"]) <= "2024-01-15" and str(bounds["max_d"]) >= "2024-12-15",
    f"min={bounds['min_d']}, max={bounds['max_d']}",
)

failed = sum(1 for c in checks if c["status"] == "FAIL")
print(f"\n{len(checks)} checks, {failed} failed")

# COMMAND ----------

spark.createDataFrame(checks).createOrReplaceTempView("dq_check_results")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM dq_check_results ORDER BY status, check;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta time travel
# MAGIC
# MAGIC Overwrite silver with a deliberate bad filter, query the previous version, then restore.
# MAGIC This is the transactional pitch — undo without restoring from backups.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Current version history for silver_visits
# MAGIC DESCRIBE HISTORY silver_visits LIMIT 10;

# COMMAND ----------

pre_count = spark.table("silver_visits").count()
history_before = spark.sql("DESCRIBE HISTORY silver_visits").collect()
version_before = history_before[0]["version"]
print(f"silver_visits before oops: {pre_count} (version {version_before})")

# Simulate a bad job: materialize summer-only rows, then overwrite
spark.sql(
    """
    CREATE OR REPLACE TEMP VIEW silver_visits_oops AS
    SELECT * FROM silver_visits
    WHERE MONTH(visit_date) BETWEEN 6 AND 8
    """
)
spark.table("silver_visits_oops").write.format("delta").mode("overwrite").saveAsTable(
    "silver_visits"
)

oops_count = spark.table("silver_visits").count()
print(f"silver_visits after bad overwrite: {oops_count}")

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY silver_visits LIMIT 5;

# COMMAND ----------

# Time travel: read the version we captured before the bad write
rows_prev = spark.sql(
    f"SELECT COUNT(*) AS cnt FROM silver_visits VERSION AS OF {version_before}"
).collect()[0]["cnt"]
print(f"rows at VERSION AS OF {version_before}: {rows_prev}")

# COMMAND ----------

# Restore via DeltaTable API (Community Tier supports this)
print(f"Restoring silver_visits to version {version_before}")
delta_tbl = DeltaTable.forName(spark, f"{catalog_db}.silver_visits")
delta_tbl.restoreToVersion(version_before)

restored = spark.table("silver_visits").count()
print(f"silver_visits after restore: {restored} (expected ~{pre_count})")

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY silver_visits LIMIT 8;

# COMMAND ----------

# MAGIC %md
# MAGIC ## EXPLAIN — how Spark plans a gold query
# MAGIC
# MAGIC Useful in the room: show predicate pushdown / join strategy without going deep on the optimizer.

# COMMAND ----------

# MAGIC %sql
# MAGIC EXPLAIN EXTENDED
# MAGIC SELECT
# MAGIC   a.attraction_name,
# MAGIC   a.total_revenue_eur,
# MAGIC   m.year_month,
# MAGIC   m.mom_revenue_pct_change
# MAGIC FROM gold_attraction_scorecard a
# MAGIC CROSS JOIN gold_monthly_trends m
# MAGIC WHERE a.attraction_type = 'theme_park'
# MAGIC   AND m.month_num = 7
# MAGIC ORDER BY a.total_revenue_eur DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cost / performance notes (short)
# MAGIC
# MAGIC - Gold tables are pre-aggregated so dashboards don't scan 75k+ fact rows per click.
# MAGIC - For larger facts: partition silver by `visit_date` month, Z-ORDER by `attraction_id`.
# MAGIC - `OPTIMIZE` + `VACUUM` after heavy overwrite cycles; skip Vacuum in this demo so time travel stays available.
# MAGIC - Community Tier: same Delta APIs; cluster size is the main limiter, not feature gaps for this pipeline.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Optional: OPTIMIZE a gold table (no-op-ish at this scale, but shows the command)
# MAGIC OPTIMIZE gold_daily_visits ZORDER BY (attraction_id, visit_date);

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary metrics dashboard

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM silver_attractions) AS attractions,
# MAGIC   (SELECT COUNT(*) FROM silver_visits) AS clean_visits,
# MAGIC   (SELECT COUNT(*) FROM silver_reviews) AS reviews,
# MAGIC   (SELECT ROUND(SUM(total_revenue_eur), 2) FROM gold_attraction_scorecard) AS total_revenue_eur,
# MAGIC   (SELECT ROUND(AVG(avg_rating), 2) FROM gold_attraction_scorecard) AS portfolio_avg_rating,
# MAGIC   (SELECT year_month FROM gold_monthly_trends ORDER BY visit_count DESC LIMIT 1) AS peak_month,
# MAGIC   (SELECT attraction_name FROM gold_attraction_scorecard ORDER BY total_revenue_eur DESC LIMIT 1) AS top_revenue_attraction;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Pipeline shape at a glance
# MAGIC SELECT 'bronze_visits' AS stage, COUNT(*) AS rows FROM bronze_visits
# MAGIC UNION ALL SELECT 'silver_visits', COUNT(*) FROM silver_visits
# MAGIC UNION ALL SELECT 'gold_daily_visits', COUNT(*) FROM gold_daily_visits
# MAGIC UNION ALL SELECT 'gold_attraction_scorecard', COUNT(*) FROM gold_attraction_scorecard
# MAGIC UNION ALL SELECT 'dq_checks_passed', SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) FROM dq_check_results
# MAGIC UNION ALL SELECT 'dq_checks_failed', SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) FROM dq_check_results;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT year_month, visit_count, revenue_eur, mom_visit_pct_change
# MAGIC FROM gold_monthly_trends
# MAGIC ORDER BY month_start;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Session wrap
# MAGIC
# MAGIC | Layer | What we did |
# MAGIC |---|---|
# MAGIC | Bronze | Landed raw CSVs, profiled messiness |
# MAGIC | Silver | Deduped, typed, normalized enums, dropped outliers |
# MAGIC | Gold | Daily facts, scorecard, MoM seasonality |
# MAGIC | Delta | Time travel restore, EXPLAIN, OPTIMIZE |
# MAGIC
# MAGIC **Optional follow-ups (post-demo):** incremental MERGE into gold, SCD2 on attractions, Delta CHECK constraints, retry around failed loads.
