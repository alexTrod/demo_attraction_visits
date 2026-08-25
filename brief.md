Databricks Tourism ETL Demo - Agent Brief
Project Context

You're building a 30-minute hands-on ETL demo for a data engineering team's weekly deep-dive session. The audience is technically proficient DEs/data scientists from different clients. The goal: showcase Databricks + Delta Lake with a realistic, relatable pipeline.

Tech Stack: Databricks Community Tier, PySpark + SQL (SQL-prioritized), Delta Lake

Deliverables

1. Synthetic Dataset Generation

Generate 3 CSV files representing raw tourism data for Dutch attractions:

attractions.csv
Columns: attraction_id, name, location, type, capacity, opening_date
Data: 10 attractions (even mix of theme parks, museums, historic sites, nature/outdoor)
Examples: Efteling, Van Gogh Museum, Kinderdijk, Keukenhof, Rijksmuseum, Rembrandt House Museum, Walibi Holland, Zaanse Schans, Canal Tours Amsterdam, Natuurmonumenten reserve
Rows: Static reference table (10 rows)
visits.csv
Columns: visit_id, attraction_id, visit_date, visitor_type (local/international/group), duration_minutes, ticket_price_eur, weather_condition
Data: 75,000 records spanning 1 year (2024-01-01 to 2024-12-31)
Distribution: Natural seasonality (summer peaks, winter lows)
Messiness (medium level):
~5% duplicate visit_ids (same record appears twice)
~3% nulls in ticket_price (free entries)
~7% nulls in weather_condition
~2% outliers (duration > 600 minutes or < 5 minutes)
Date formatting inconsistency (~50 records with "DD/MM/YYYY" instead of ISO format)
Visitor_type inconsistencies (typos: "lokaal", "Local", "LOCAL")
reviews.csv
Columns: review_id, visit_id, rating (1-5), review_text, review_date
Data: ~60,000 records (not all visits have reviews)
Messiness (medium level):
~10% missing review_text (null)
Review dates sometimes after visit_date (data entry lag)
Unstructured text (mixed languages: Dutch, English, emojis)
~1% corrupted unicode characters
2. Databricks Notebooks (SQL-prioritized, PySpark secondary)

Create 4 pre-built, executable notebooks (ready to run in Databricks):

Notebook 1: 01_bronze_ingest.py

Goal: Land raw data, inspect messiness

Load 3 CSVs into Delta bronze tables
Quick data profiling (row counts, nulls, sample data)
SQL queries to show data quality issues:
Duplicates in visits
Type inconsistencies
Missing values distribution
Show raw vs cleaned comparison (tease the transformation)
Notebook 2: 02_silver_transform.py

Goal: Clean, standardize, dedupe

Deduplicate visits (keep latest by timestamp)
Standardize date formats (SQL: to_date())
Handle nulls strategically (drop vs impute based on column)
Normalize visitor_type (SQL: upper(), trim())
Type casting (prices to decimal, durations to int)
Remove outliers (duration outside realistic range)
Write to silver Delta tables with schema enforcement
Notebook 3: 03_gold_aggregations.py

Goal: Business-ready metrics

Aggregate visits by attraction, date, visitor_type
Calculate KPIs: daily revenue, occupancy rate, avg visit duration
Join with reviews: avg rating by attraction
Seasonality analysis (month-over-month trends)
Top attractions by revenue and visitor count
Write to gold Delta tables
Notebook 4: 04_quality_checks_and_delta_magic.py

Goal: Show Delta features + data validation

Data quality assertions (row counts, freshness checks)
Delta time travel: query historical data
Show EXPLAIN on a gold query (Databricks optimization)
Optional: Brief mention of cost/performance tuning
Summary metrics dashboard
3. Notebook Structure

Per notebook:

Clear markdown sections (Setup, Ingest/Transform, Analysis, Results)
Mix SQL and PySpark (prioritize SQL for each step where applicable)
Pre-executed cells where relevant (show output, not just code)
Comments explaining delta/Databricks features

The comments should not sound like LLM 

 ~5-8 min per notebook (fits 20-min execution window) 

Technical Requirements Python version: 3.8+ Databricks runtime: Latest (community tier compatible) Libraries: pyspark.sql, delta, standard Databricks notebooks No external APIs: All data synthetic and self-contained Data format: CSV → Delta pipeline Tone & Audience Audience: Data engineers (technical, experienced with SQL/Spark) Tone: Practical, show-don't-tell. Real problems, real solutions. Avoid: Marketing speak, theoretical fluff. Focus on patterns they'll use. Highlight: Delta transactions, SQL efficiency, data quality, incremental thinking Optional Enhancements (Post-Demo) Add incremental load logic (how to update gold tables daily) SCD Type 2 for attraction metadata changes Constraint checks (Delta constraints feature) Error handling/retry logic for production pipelines File Output Synthetic data: 3 CSV files ready to upload to Databricks workspace Notebooks: 4 .py files (Databricks notebook format) ready to import All self-contained, no external dependencies