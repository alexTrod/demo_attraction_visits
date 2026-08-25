# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold Aggregations
# MAGIC
# MAGIC Business-ready metrics on top of silver. These are the tables a dashboard or analyst would query.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

catalog_db = "tourism_demo"
spark.sql(f"USE {catalog_db}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Daily grain — visits by attraction / date / visitor_type

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_daily_visits AS
# MAGIC SELECT
# MAGIC   v.visit_date,
# MAGIC   v.attraction_id,
# MAGIC   a.name AS attraction_name,
# MAGIC   a.attraction_type,
# MAGIC   a.location,
# MAGIC   a.capacity,
# MAGIC   v.visitor_type,
# MAGIC   COUNT(*) AS visit_count,
# MAGIC   ROUND(SUM(COALESCE(v.ticket_price_eur, 0)), 2) AS revenue_eur,
# MAGIC   ROUND(AVG(v.duration_minutes), 1) AS avg_duration_minutes,
# MAGIC   ROUND(AVG(v.ticket_price_eur), 2) AS avg_ticket_price_eur,
# MAGIC   -- occupancy vs stated daily capacity (soft metric; capacity is a ceiling, not a schedule)
# MAGIC   ROUND(100.0 * COUNT(*) / a.capacity, 2) AS occupancy_pct
# MAGIC FROM silver_visits v
# MAGIC INNER JOIN silver_attractions a ON v.attraction_id = a.attraction_id
# MAGIC GROUP BY
# MAGIC   v.visit_date,
# MAGIC   v.attraction_id,
# MAGIC   a.name,
# MAGIC   a.attraction_type,
# MAGIC   a.location,
# MAGIC   a.capacity,
# MAGIC   v.visitor_type;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM gold_daily_visits
# MAGIC ORDER BY visit_date, attraction_id, visitor_type
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Attraction scorecard — revenue, volume, ratings

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_attraction_scorecard AS
# MAGIC WITH visit_stats AS (
# MAGIC   SELECT
# MAGIC     attraction_id,
# MAGIC     COUNT(*) AS total_visits,
# MAGIC     ROUND(SUM(COALESCE(ticket_price_eur, 0)), 2) AS total_revenue_eur,
# MAGIC     ROUND(AVG(duration_minutes), 1) AS avg_duration_minutes,
# MAGIC     SUM(CASE WHEN visitor_type = 'international' THEN 1 ELSE 0 END) AS international_visits,
# MAGIC     SUM(CASE WHEN visitor_type = 'local' THEN 1 ELSE 0 END) AS local_visits,
# MAGIC     SUM(CASE WHEN visitor_type = 'group' THEN 1 ELSE 0 END) AS group_visits
# MAGIC   FROM silver_visits
# MAGIC   GROUP BY attraction_id
# MAGIC ),
# MAGIC review_stats AS (
# MAGIC   SELECT
# MAGIC     v.attraction_id,
# MAGIC     COUNT(r.review_id) AS review_count,
# MAGIC     ROUND(AVG(r.rating), 2) AS avg_rating,
# MAGIC     SUM(CASE WHEN r.rating <= 2 THEN 1 ELSE 0 END) AS low_ratings
# MAGIC   FROM silver_reviews r
# MAGIC   INNER JOIN silver_visits v ON r.visit_id = v.visit_id
# MAGIC   GROUP BY v.attraction_id
# MAGIC )
# MAGIC SELECT
# MAGIC   a.attraction_id,
# MAGIC   a.name AS attraction_name,
# MAGIC   a.attraction_type,
# MAGIC   a.location,
# MAGIC   a.capacity,
# MAGIC   vs.total_visits,
# MAGIC   vs.total_revenue_eur,
# MAGIC   vs.avg_duration_minutes,
# MAGIC   vs.international_visits,
# MAGIC   vs.local_visits,
# MAGIC   vs.group_visits,
# MAGIC   COALESCE(rs.review_count, 0) AS review_count,
# MAGIC   rs.avg_rating,
# MAGIC   COALESCE(rs.low_ratings, 0) AS low_ratings,
# MAGIC   ROUND(vs.total_revenue_eur / NULLIF(vs.total_visits, 0), 2) AS revenue_per_visit
# MAGIC FROM silver_attractions a
# MAGIC LEFT JOIN visit_stats vs ON a.attraction_id = vs.attraction_id
# MAGIC LEFT JOIN review_stats rs ON a.attraction_id = rs.attraction_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM gold_attraction_scorecard
# MAGIC ORDER BY total_revenue_eur DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Seasonality — month-over-month

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_monthly_trends AS
# MAGIC WITH monthly AS (
# MAGIC   SELECT
# MAGIC     CAST(DATE_TRUNC('MONTH', visit_date) AS DATE) AS month_start,
# MAGIC     MONTH(visit_date) AS month_num,
# MAGIC     DATE_FORMAT(visit_date, 'yyyy-MM') AS year_month,
# MAGIC     COUNT(*) AS visit_count,
# MAGIC     ROUND(SUM(COALESCE(ticket_price_eur, 0)), 2) AS revenue_eur,
# MAGIC     ROUND(AVG(duration_minutes), 1) AS avg_duration_minutes,
# MAGIC     COUNT(DISTINCT attraction_id) AS active_attractions
# MAGIC   FROM silver_visits
# MAGIC   GROUP BY 1, 2, 3
# MAGIC )
# MAGIC SELECT
# MAGIC   year_month,
# MAGIC   month_start,
# MAGIC   month_num,
# MAGIC   visit_count,
# MAGIC   revenue_eur,
# MAGIC   avg_duration_minutes,
# MAGIC   active_attractions,
# MAGIC   LAG(visit_count) OVER (ORDER BY month_start) AS prev_month_visits,
# MAGIC   ROUND(
# MAGIC     100.0 * (visit_count - LAG(visit_count) OVER (ORDER BY month_start))
# MAGIC       / NULLIF(LAG(visit_count) OVER (ORDER BY month_start), 0),
# MAGIC     2
# MAGIC   ) AS mom_visit_pct_change,
# MAGIC   LAG(revenue_eur) OVER (ORDER BY month_start) AS prev_month_revenue,
# MAGIC   ROUND(
# MAGIC     100.0 * (revenue_eur - LAG(revenue_eur) OVER (ORDER BY month_start))
# MAGIC       / NULLIF(LAG(revenue_eur) OVER (ORDER BY month_start), 0),
# MAGIC     2
# MAGIC   ) AS mom_revenue_pct_change
# MAGIC FROM monthly
# MAGIC ORDER BY month_start;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM gold_monthly_trends
# MAGIC ORDER BY month_start;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Top attractions

# COMMAND ----------

# MAGIC %sql
# MAGIC -- By revenue
# MAGIC SELECT
# MAGIC   attraction_name,
# MAGIC   attraction_type,
# MAGIC   total_visits,
# MAGIC   total_revenue_eur,
# MAGIC   avg_rating,
# MAGIC   revenue_per_visit
# MAGIC FROM gold_attraction_scorecard
# MAGIC ORDER BY total_revenue_eur DESC
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- By visitor count
# MAGIC SELECT
# MAGIC   attraction_name,
# MAGIC   attraction_type,
# MAGIC   total_visits,
# MAGIC   total_revenue_eur,
# MAGIC   avg_rating
# MAGIC FROM gold_attraction_scorecard
# MAGIC ORDER BY total_visits DESC
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Visitor mix & weather snapshot

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_visitor_mix AS
# MAGIC SELECT
# MAGIC   visitor_type,
# MAGIC   COUNT(*) AS visits,
# MAGIC   ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_of_visits,
# MAGIC   ROUND(SUM(COALESCE(ticket_price_eur, 0)), 2) AS revenue_eur,
# MAGIC   ROUND(AVG(duration_minutes), 1) AS avg_duration
# MAGIC FROM silver_visits
# MAGIC GROUP BY visitor_type;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM gold_visitor_mix ORDER BY visits DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Optional cut: revenue by weather (null weather excluded from labels)
# MAGIC SELECT
# MAGIC   COALESCE(weather_condition, 'unknown') AS weather_condition,
# MAGIC   COUNT(*) AS visits,
# MAGIC   ROUND(SUM(COALESCE(ticket_price_eur, 0)), 2) AS revenue_eur,
# MAGIC   ROUND(AVG(duration_minutes), 1) AS avg_duration
# MAGIC FROM silver_visits
# MAGIC GROUP BY 1
# MAGIC ORDER BY visits DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold inventory

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'gold_daily_visits' AS table_name, COUNT(*) AS rows FROM gold_daily_visits
# MAGIC UNION ALL
# MAGIC SELECT 'gold_attraction_scorecard', COUNT(*) FROM gold_attraction_scorecard
# MAGIC UNION ALL
# MAGIC SELECT 'gold_monthly_trends', COUNT(*) FROM gold_monthly_trends
# MAGIC UNION ALL
# MAGIC SELECT 'gold_visitor_mix', COUNT(*) FROM gold_visitor_mix;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Takeaways
# MAGIC
# MAGIC - Daily grain keeps visitor_type so mix shifts don't get averaged away.
# MAGIC - Occupancy uses stated capacity as a ceiling — treat it as directional, not GAAP.
# MAGIC - MoM uses `LAG` over month — no third-party calendar table needed for this demo.
# MAGIC - Next: quality checks, time travel, and `EXPLAIN`.
