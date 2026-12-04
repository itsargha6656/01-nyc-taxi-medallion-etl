-- AI/BI dashboard datasets for the NYC Taxi project
-- In Databricks: Dashboards > Create dashboard > Data tab > "Create from SQL", paste one query per dataset.
-- Suggested widget for each dataset is noted above it.

-- Dataset: kpis  (4 counter widgets: trips, revenue, avg fare, rejected %)
SELECT
  (SELECT SUM(trips)   FROM workspace.nyc_taxi.gold_daily_kpis) AS total_trips,
  (SELECT SUM(revenue) FROM workspace.nyc_taxi.gold_daily_kpis) AS total_revenue,
  (SELECT ROUND(SUM(revenue) / SUM(trips), 2) FROM workspace.nyc_taxi.gold_daily_kpis) AS avg_fare,
  (SELECT ROUND(COUNT(*) * 100.0 /
          (COUNT(*) + (SELECT COUNT(*) FROM workspace.nyc_taxi.silver_trips)), 2)
     FROM workspace.nyc_taxi.silver_trips_rejected) AS rejected_pct;

-- Dataset: daily  (line chart: x = pickup_date, y = trips and trips_7d_avg)
SELECT pickup_date, trips, trips_7d_avg, revenue
FROM workspace.nyc_taxi.gold_daily_kpis
ORDER BY pickup_date;

-- Dataset: heatmap  (heatmap: x = pickup_hour, y = pickup_day_of_week, color = trips)
SELECT pickup_day_num, pickup_day_of_week, pickup_hour, trips, avg_fare
FROM workspace.nyc_taxi.gold_hourly_demand;

-- Dataset: routes  (bar chart: y = route, x = trips)
SELECT CONCAT(pickup_zip, ' → ', dropoff_zip) AS route, trips, avg_fare, avg_duration_min
FROM workspace.nyc_taxi.gold_top_routes
ORDER BY route_rank
LIMIT 10;

-- Dataset: fare_bands  (bar chart: x = fare_band, y = pct_of_trips)
SELECT fare_band, trips, pct_of_trips
FROM workspace.nyc_taxi.gold_fare_band_mix
ORDER BY fare_band;

-- Dataset: data_quality  (table widget)
SELECT reject_reason, COUNT(*) AS rows_rejected
FROM workspace.nyc_taxi.silver_trips_rejected
GROUP BY reject_reason
ORDER BY rows_rejected DESC;
