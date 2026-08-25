# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver Transform
# MAGIC
# MAGIC Clean, standardize, dedupe. Output is typed Delta tables you can actually join on.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

catalog_db = "tourism_demo"
spark.sql(f"USE {catalog_db}")

# Realistic visit length for these attractions (minutes)
DURATION_MIN = 5
DURATION_MAX = 600

print(f"database={catalog_db}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Attractions — light typing
# MAGIC
# MAGIC Reference table is already clean; enforce types and write silver.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE silver_attractions AS
# MAGIC SELECT
# MAGIC   attraction_id,
# MAGIC   name,
# MAGIC   location,
# MAGIC   type AS attraction_type,
# MAGIC   CAST(capacity AS INT) AS capacity,
# MAGIC   TO_DATE(opening_date, 'yyyy-MM-dd') AS opening_date,
# MAGIC   ingested_at
# MAGIC FROM bronze_attractions;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT attraction_type, COUNT(*) AS cnt, SUM(capacity) AS total_capacity
# MAGIC FROM silver_attractions
# MAGIC GROUP BY attraction_type
# MAGIC ORDER BY cnt DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Visits — dedupe, dates, enums, outliers
# MAGIC
# MAGIC Order of operations matters:
# MAGIC 1. Parse dates (both formats)
# MAGIC 2. Normalize visitor_type
# MAGIC 3. Cast numerics
# MAGIC 4. Prefer the more complete row when keys collide
# MAGIC 5. Drop duration outliers

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Mapping table for the typos / casing we saw in bronze
# MAGIC CREATE OR REPLACE TEMP VIEW visitor_type_map AS
# MAGIC SELECT * FROM VALUES
# MAGIC   ('local', 'local'),
# MAGIC   ('lokaal', 'local'),
# MAGIC   ('international', 'international'),
# MAGIC   ('internationaal', 'international'),
# MAGIC   ('intl', 'international'),
# MAGIC   ('group', 'group'),
# MAGIC   ('groep', 'group')
# MAGIC AS t(raw_value, visitor_type);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW visits_staged AS
# MAGIC SELECT
# MAGIC   v.visit_id,
# MAGIC   v.attraction_id,
# MAGIC   COALESCE(
# MAGIC     TO_DATE(v.visit_date, 'yyyy-MM-dd'),
# MAGIC     TO_DATE(v.visit_date, 'dd/MM/yyyy')
# MAGIC   ) AS visit_date,
# MAGIC   m.visitor_type,
# MAGIC   CAST(v.duration_minutes AS INT) AS duration_minutes,
# MAGIC   CAST(NULLIF(v.ticket_price_eur, '') AS DECIMAL(10, 2)) AS ticket_price_eur,
# MAGIC   NULLIF(TRIM(v.weather_condition), '') AS weather_condition,
# MAGIC   v.source_row_id,
# MAGIC   v.ingested_at,
# MAGIC   -- prefer rows with a price when deduping identical keys
# MAGIC   CASE WHEN NULLIF(v.ticket_price_eur, '') IS NOT NULL THEN 1 ELSE 0 END AS has_price
# MAGIC FROM bronze_visits v
# MAGIC LEFT JOIN visitor_type_map m
# MAGIC   ON LOWER(TRIM(v.visitor_type)) = m.raw_value;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Anything that didn't map?
# MAGIC SELECT visitor_type, COUNT(*) AS cnt
# MAGIC FROM (
# MAGIC   SELECT LOWER(TRIM(visitor_type)) AS visitor_type FROM bronze_visits
# MAGIC )
# MAGIC WHERE visitor_type NOT IN (SELECT raw_value FROM visitor_type_map)
# MAGIC GROUP BY 1;

# COMMAND ----------

# Deduplicate in PySpark so we can keep "latest" by source_row_id.
# SQL QUALIFY works on DBR too; this version is explicit about the tie-break.

w = Window.partitionBy("visit_id").orderBy(
    F.col("has_price").desc(),
    F.col("source_row_id").desc(),
)

visits_deduped = (
    spark.table("visits_staged")
    .withColumn("rn", F.row_number().over(w))
    .filter(F.col("rn") == 1)
    .drop("rn", "has_price", "source_row_id")
)

visits_clean = visits_deduped.filter(
    F.col("visit_date").isNotNull()
    & F.col("visitor_type").isNotNull()
    & F.col("duration_minutes").between(DURATION_MIN, DURATION_MAX)
)

(
    visits_clean.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_visits")
)

print(f"silver_visits rows: {spark.table('silver_visits').count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Null strategy
# MAGIC
# MAGIC | Column | Approach | Why |
# MAGIC |---|---|---|
# MAGIC | `ticket_price_eur` | keep nulls | free / comp entries are real |
# MAGIC | `weather_condition` | keep nulls | unknown weather ≠ invent sunny |
# MAGIC | `visitor_type` | drop if unmapped | can't aggregate on garbage enums |
# MAGIC | `duration_minutes` | drop outliers | sensor/entry errors, not real visits |

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS rows,
# MAGIC   COUNT(DISTINCT visit_id) AS distinct_visit_ids,
# MAGIC   SUM(CASE WHEN ticket_price_eur IS NULL THEN 1 ELSE 0 END) AS null_prices_kept,
# MAGIC   SUM(CASE WHEN weather_condition IS NULL THEN 1 ELSE 0 END) AS null_weather_kept,
# MAGIC   MIN(duration_minutes) AS min_dur,
# MAGIC   MAX(duration_minutes) AS max_dur,
# MAGIC   MIN(visit_date) AS min_date,
# MAGIC   MAX(visit_date) AS max_date
# MAGIC FROM silver_visits;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT visitor_type, COUNT(*) AS cnt
# MAGIC FROM silver_visits
# MAGIC GROUP BY visitor_type
# MAGIC ORDER BY cnt DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reviews — types + light text cleanup

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE silver_reviews AS
# MAGIC SELECT
# MAGIC   r.review_id,
# MAGIC   r.visit_id,
# MAGIC   CAST(r.rating AS INT) AS rating,
# MAGIC   NULLIF(TRIM(r.review_text), '') AS review_text,
# MAGIC   TO_DATE(r.review_date, 'yyyy-MM-dd') AS review_date,
# MAGIC   r.ingested_at
# MAGIC FROM bronze_reviews r
# MAGIC WHERE CAST(r.rating AS INT) BETWEEN 1 AND 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Reviews that landed after the visit (entry lag) — keep them, just flag
# MAGIC CREATE OR REPLACE TEMP VIEW reviews_with_lag AS
# MAGIC SELECT
# MAGIC   r.review_id,
# MAGIC   r.visit_id,
# MAGIC   r.rating,
# MAGIC   r.review_date,
# MAGIC   v.visit_date,
# MAGIC   DATEDIFF(r.review_date, v.visit_date) AS days_after_visit
# MAGIC FROM silver_reviews r
# MAGIC INNER JOIN silver_visits v ON r.visit_id = v.visit_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS matched_reviews,
# MAGIC   SUM(CASE WHEN days_after_visit > 0 THEN 1 ELSE 0 END) AS review_after_visit,
# MAGIC   SUM(CASE WHEN days_after_visit > 7 THEN 1 ELSE 0 END) AS lag_over_1_week,
# MAGIC   ROUND(AVG(days_after_visit), 2) AS avg_lag_days
# MAGIC FROM reviews_with_lag;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS review_rows,
# MAGIC   SUM(CASE WHEN review_text IS NULL THEN 1 ELSE 0 END) AS null_text_kept,
# MAGIC   ROUND(AVG(rating), 2) AS avg_rating
# MAGIC FROM silver_reviews;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze → silver delta

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze_visits' AS table_name, COUNT(*) AS rows FROM bronze_visits
# MAGIC UNION ALL
# MAGIC SELECT 'silver_visits', COUNT(*) FROM silver_visits
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_reviews', COUNT(*) FROM bronze_reviews
# MAGIC UNION ALL
# MAGIC SELECT 'silver_reviews', COUNT(*) FROM silver_reviews
# MAGIC UNION ALL
# MAGIC SELECT 'silver_attractions', COUNT(*) FROM silver_attractions;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema check

# COMMAND ----------

for t in ["silver_attractions", "silver_visits", "silver_reviews"]:
    print(f"\n=== {t} ===")
    spark.table(t).printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Takeaways
# MAGIC
# MAGIC - Deduping needs an explicit tie-break (`has_price`, then `source_row_id`).
# MAGIC - `TO_DATE` with two formats covers the ISO / EU mix without a UDF.
# MAGIC - Nulls are a product decision, not a default `fillna(0)`.
# MAGIC - Next: gold aggregations and KPIs.
