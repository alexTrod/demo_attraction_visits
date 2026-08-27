# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # 01. Bronze - Ingest

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG DEV
# MAGIC SELECT current_catalog()

# COMMAND ----------

from pyspark.sql import functions as F

path = "file:/Workspace/Users/alexandra.feldman@rockfeather.com/demo_attraction_visits/data"
schema = "tourism_demo"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
spark.sql(f"USE {schema}")

print(f"path={path}")
print(f"database={schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingest : CSV → Delta bronze

# COMMAND ----------

attractions_raw = (
    spark.read.option("header", True)
    .option("inferSchema", False)
    .csv(f"{path}/attractions.csv")
    .withColumn("ingested_at", F.current_timestamp())
)

visits_raw = (
    spark.read.option("header", True)
    .option("inferSchema", False)
    .csv(f"{path}/visits.csv")
    .withColumn("ingested_at", F.current_timestamp())
    .withColumn("source_row_id", F.monotonically_increasing_id())
)

reviews_raw = (
    spark.read.option("header", True)
    .option("inferSchema", False)
    .csv(f"{path}/reviews.csv")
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

display(reviews_raw)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Profiling : row counts & nulls

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze_attractions' AS table_name, COUNT(*) AS row_count FROM bronze_attractions
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_visits', COUNT(*) FROM bronze_visits
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_reviews', COUNT(*) FROM bronze_reviews;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- attractions look clean (reference data)
# MAGIC SELECT * FROM bronze_attractions ORDER BY attraction_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- null / blank rates on visits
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
# MAGIC -- review sparsity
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
# MAGIC eg.: duplicate keys, inconsistent enums, mixed date formats

# COMMAND ----------

# MAGIC %sql
# MAGIC -- duplicate visit_ids (same key, multiple rows)
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT visit_id) AS distinct_visit_ids,
# MAGIC   COUNT(*) - COUNT(DISTINCT visit_id) AS duplicate_extra_rows
# MAGIC FROM bronze_visits;

# COMMAND ----------

# MAGIC %sql
# MAGIC --sample duplicated keys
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
# MAGIC -- Date formats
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
# MAGIC -- duration outliers: sub-5 min or over 10 hours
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
# MAGIC -- look for messy visit rows
# MAGIC SELECT *
# MAGIC FROM bronze_visits
# MAGIC WHERE visitor_type RLIKE '(?i)lokaal|groep|intl'
# MAGIC    OR visit_date RLIKE '/'
# MAGIC    OR ticket_price_eur IS NULL
# MAGIC    OR ticket_price_eur = ''
# MAGIC LIMIT 20;