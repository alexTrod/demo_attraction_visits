# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze Ingest
# MAGIC
# MAGIC Land the raw tourism CSVs into Delta and poke at the messiness before we clean anything.
# MAGIC
# MAGIC **Expect:** ~10 attractions, ~78k visit rows (includes dupes), ~60k reviews.
# MAGIC
# MAGIC Upload the three CSVs to DBFS (or a UC volume) and set `raw_path` below to match.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

from pyspark.sql import functions as F

# Community / workspace: drop CSVs under this folder (FileStore works fine)
raw_path = "/FileStore/tourism/raw"
catalog_db = "tourism_demo"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {catalog_db}")
spark.sql(f"USE {catalog_db}")

print(f"raw_path={raw_path}")
print(f"database={catalog_db}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingest — CSV → Delta bronze
# MAGIC
# MAGIC Read everything as strings first. Schema enforcement comes in silver; bronze should look like the source files.

# COMMAND ----------

attractions_raw = (
    spark.read.option("header", True)
    .option("inferSchema", False)
    .csv(f"{raw_path}/attractions.csv")
    .withColumn("ingested_at", F.current_timestamp())
)

visits_raw = (
    spark.read.option("header", True)
    .option("inferSchema", False)
    .csv(f"{raw_path}/visits.csv")
    .withColumn("ingested_at", F.current_timestamp())
    .withColumn("source_row_id", F.monotonically_increasing_id())
)

reviews_raw = (
    spark.read.option("header", True)
    .option("inferSchema", False)
    .csv(f"{raw_path}/reviews.csv")
    .withColumn("ingested_at", F.current_timestamp())
)

attractions_raw.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable("bronze_attractions")

visits_raw.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable("bronze_visits")

reviews_raw.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable("bronze_reviews")

print("Bronze tables written: bronze_attractions, bronze_visits, bronze_reviews")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Profiling — row counts & nulls

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze_attractions' AS table_name, COUNT(*) AS row_count FROM bronze_attractions
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_visits', COUNT(*) FROM bronze_visits
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_reviews', COUNT(*) FROM bronze_reviews;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Attractions look clean (reference data)
# MAGIC SELECT * FROM bronze_attractions ORDER BY attraction_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Null / blank rates on visits
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   SUM(CASE WHEN visit_id IS NULL OR visit_id = '' THEN 1 ELSE 0 END) AS null_visit_id,
# MAGIC   SUM(CASE WHEN ticket_price_eur IS NULL OR ticket_price_eur = '' THEN 1 ELSE 0 END) AS null_ticket_price,
# MAGIC   SUM(CASE WHEN weather_condition IS NULL OR weather_condition = '' THEN 1 ELSE 0 END) AS null_weather,
# MAGIC   SUM(CASE WHEN duration_minutes IS NULL OR duration_minutes = '' THEN 1 ELSE 0 END) AS null_duration,
# MAGIC   ROUND(
# MAGIC     100.0 * SUM(CASE WHEN ticket_price_eur IS NULL OR ticket_price_eur = '' THEN 1 ELSE 0 END) / COUNT(*),
# MAGIC     2
# MAGIC   ) AS pct_null_ticket_price,
# MAGIC   ROUND(
# MAGIC     100.0 * SUM(CASE WHEN weather_condition IS NULL OR weather_condition = '' THEN 1 ELSE 0 END) / COUNT(*),
# MAGIC     2
# MAGIC   ) AS pct_null_weather
# MAGIC FROM bronze_visits;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Review text sparsity
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_reviews,
# MAGIC   SUM(CASE WHEN review_text IS NULL OR review_text = '' THEN 1 ELSE 0 END) AS missing_text,
# MAGIC   ROUND(
# MAGIC     100.0 * SUM(CASE WHEN review_text IS NULL OR review_text = '' THEN 1 ELSE 0 END) / COUNT(*),
# MAGIC     2
# MAGIC   ) AS pct_missing_text
# MAGIC FROM bronze_reviews;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data quality issues
# MAGIC
# MAGIC Same patterns you'll see in production extracts: duplicate keys, inconsistent enums, mixed date formats.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Duplicate visit_ids (same key, multiple rows)
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT visit_id) AS distinct_visit_ids,
# MAGIC   COUNT(*) - COUNT(DISTINCT visit_id) AS duplicate_extra_rows
# MAGIC FROM bronze_visits;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sample duplicated keys
# MAGIC SELECT visit_id, COUNT(*) AS cnt
# MAGIC FROM bronze_visits
# MAGIC GROUP BY visit_id
# MAGIC HAVING COUNT(*) > 1
# MAGIC ORDER BY cnt DESC, visit_id
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- visitor_type is not a clean enum yet
# MAGIC SELECT visitor_type, COUNT(*) AS cnt
# MAGIC FROM bronze_visits
# MAGIC GROUP BY visitor_type
# MAGIC ORDER BY cnt DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Date formats: most ISO, a handful of DD/MM/YYYY
# MAGIC SELECT
# MAGIC   CASE
# MAGIC     WHEN visit_date RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN 'ISO_YYYY-MM-DD'
# MAGIC     WHEN visit_date RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$' THEN 'DD/MM/YYYY'
# MAGIC     ELSE 'other'
# MAGIC   END AS date_format,
# MAGIC   COUNT(*) AS cnt
# MAGIC FROM bronze_visits
# MAGIC GROUP BY 1
# MAGIC ORDER BY cnt DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Duration outliers: sub-5 min or over 10 hours
# MAGIC SELECT
# MAGIC   SUM(CASE WHEN CAST(duration_minutes AS INT) < 5 THEN 1 ELSE 0 END) AS too_short,
# MAGIC   SUM(CASE WHEN CAST(duration_minutes AS INT) > 600 THEN 1 ELSE 0 END) AS too_long,
# MAGIC   MIN(CAST(duration_minutes AS INT)) AS min_duration,
# MAGIC   MAX(CAST(duration_minutes AS INT)) AS max_duration,
# MAGIC   ROUND(AVG(CAST(duration_minutes AS INT)), 1) AS avg_duration
# MAGIC FROM bronze_visits
# MAGIC WHERE duration_minutes IS NOT NULL AND duration_minutes != '';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Peek at messy visit rows
# MAGIC SELECT *
# MAGIC FROM bronze_visits
# MAGIC WHERE visitor_type RLIKE '(?i)lokaal|groep|intl'
# MAGIC    OR visit_date RLIKE '/'
# MAGIC    OR ticket_price_eur IS NULL
# MAGIC    OR ticket_price_eur = ''
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Teaser — raw vs a quick cleanup
# MAGIC
# MAGIC Not the real silver pass — just enough to show why standardization matters.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW visits_quick_clean AS
# MAGIC SELECT
# MAGIC   visit_id,
# MAGIC   attraction_id,
# MAGIC   COALESCE(
# MAGIC     TO_DATE(visit_date, 'yyyy-MM-dd'),
# MAGIC     TO_DATE(visit_date, 'dd/MM/yyyy')
# MAGIC   ) AS visit_date,
# MAGIC   LOWER(TRIM(visitor_type)) AS visitor_type_raw_norm,
# MAGIC   CAST(duration_minutes AS INT) AS duration_minutes,
# MAGIC   CAST(ticket_price_eur AS DECIMAL(10, 2)) AS ticket_price_eur,
# MAGIC   NULLIF(weather_condition, '') AS weather_condition
# MAGIC FROM bronze_visits;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Still messy after a light touch: typos remain, dupes remain
# MAGIC SELECT visitor_type_raw_norm, COUNT(*) AS cnt
# MAGIC FROM visits_quick_clean
# MAGIC GROUP BY 1
# MAGIC ORDER BY cnt DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   'bronze' AS stage,
# MAGIC   COUNT(*) AS rows,
# MAGIC   COUNT(DISTINCT visit_id) AS distinct_ids
# MAGIC FROM bronze_visits
# MAGIC UNION ALL
# MAGIC SELECT
# MAGIC   'after_date_cast_only',
# MAGIC   COUNT(*),
# MAGIC   COUNT(DISTINCT visit_id)
# MAGIC FROM visits_quick_clean;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Takeaways
# MAGIC
# MAGIC - Bronze = faithful copy of source + a load timestamp. Don't "fix" here.
# MAGIC - Dupes, enum drift, mixed dates, and nulls are all visible with plain SQL.
# MAGIC - Next notebook: silver — dedupe, normalize `visitor_type`, cast types, drop duration outliers.
