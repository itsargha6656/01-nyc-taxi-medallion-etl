-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Gold: business-ready aggregates in SQL
-- MAGIC
-- MAGIC Five small tables that answer the questions an operations team would ask. They feed the dashboard in `04_visualize` and `dashboard/dashboard_queries.sql`.
-- MAGIC
-- MAGIC If you changed the catalog or schema in `00_config`, change the two `USE` lines below too.

-- COMMAND ----------

USE CATALOG workspace;
USE SCHEMA nyc_taxi;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Daily KPIs with a 7-day moving average

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_daily_kpis
COMMENT 'One row per day: volume, revenue and trip profile'
AS
SELECT
  pickup_date,
  COUNT(*)                          AS trips,
  ROUND(SUM(fare_amount), 2)        AS revenue,
  ROUND(AVG(fare_amount), 2)        AS avg_fare,
  ROUND(AVG(trip_distance), 2)      AS avg_distance_mi,
  ROUND(AVG(trip_duration_min), 1)  AS avg_duration_min,
  ROUND(AVG(COUNT(*)) OVER (ORDER BY pickup_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 1) AS trips_7d_avg,
  ROUND(SUM(SUM(fare_amount)) OVER (ORDER BY pickup_date), 2)                                 AS cumulative_revenue
FROM silver_trips
GROUP BY pickup_date;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Demand by weekday and hour (for a heatmap)

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_hourly_demand
COMMENT 'Trips and pricing by day of week and hour of day'
AS
SELECT
  pickup_day_num,
  pickup_day_of_week,
  pickup_hour,
  COUNT(*)                       AS trips,
  ROUND(AVG(fare_amount), 2)     AS avg_fare,
  ROUND(AVG(avg_speed_mph), 1)   AS avg_speed_mph
FROM silver_trips
GROUP BY pickup_day_num, pickup_day_of_week, pickup_hour;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Top 25 routes, ranked with a window function

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_top_routes
COMMENT 'Most frequent pickup to dropoff zip pairs'
AS
SELECT * FROM (
  SELECT
    pickup_zip,
    dropoff_zip,
    COUNT(*)                          AS trips,
    ROUND(AVG(fare_amount), 2)        AS avg_fare,
    ROUND(AVG(trip_duration_min), 1)  AS avg_duration_min,
    RANK() OVER (ORDER BY COUNT(*) DESC) AS route_rank
  FROM silver_trips
  GROUP BY pickup_zip, dropoff_zip
) ranked
WHERE route_rank <= 25;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Revenue share by pickup zip

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_pickup_zip_summary
COMMENT 'Revenue and share of total revenue per pickup zip'
AS
SELECT
  pickup_zip,
  COUNT(*)                                                         AS trips,
  ROUND(SUM(fare_amount), 2)                                       AS revenue,
  ROUND(SUM(fare_amount) / SUM(SUM(fare_amount)) OVER () * 100, 2) AS pct_of_revenue
FROM silver_trips
GROUP BY pickup_zip;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Fare band mix

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_fare_band_mix
COMMENT 'How trips split across fare bands'
AS
SELECT
  fare_band,
  COUNT(*)                                             AS trips,
  ROUND(COUNT(*) / SUM(COUNT(*)) OVER () * 100, 1)     AS pct_of_trips,
  ROUND(AVG(trip_distance), 2)                         AS avg_distance_mi
FROM silver_trips
GROUP BY fare_band;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Quick check

-- COMMAND ----------

SELECT * FROM gold_daily_kpis ORDER BY pickup_date LIMIT 10;
