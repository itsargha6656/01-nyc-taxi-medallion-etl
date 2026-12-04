# NYC Taxi Trips: Incremental Medallion ETL on Databricks

An end-to-end lakehouse pipeline on **Databricks Free Edition**. It ingests NYC taxi trips incrementally, cleans and validates them with PySpark, models business aggregates in SQL on Delta tables, and visualizes the results.

**Stack:** PySpark · Spark SQL · Delta Lake · Unity Catalog · Lakeflow Jobs · matplotlib / AI/BI dashboards

## Architecture

```mermaid
flowchart LR
    A[samples.nyctaxi.trips] -->|high-watermark load| B[(bronze_trips)]
    W[(etl_watermarks)] -.tracks last load.- B
    B -->|clean, enrich, validate| C[(silver_trips)]
    B -->|failed rules + reason| R[(silver_trips_rejected)]
    C -->|SQL aggregates| D[(gold_* tables)]
    D --> E[Charts and dashboard]
    C -.quality metrics.-> Q[(dq_log)]
```

## What this project demonstrates

| Skill | Where |
| --- | --- |
| Incremental ETL | `01_bronze_ingest`: a high-watermark control table, so each run loads only new trips and re-runs never duplicate data |
| PySpark transformations | `02_silver_transform`: derived metrics (duration, speed, fare per mile), time features, window-function dedupe |
| Data quality | 9 validation rules; bad rows go to a quarantine table with the reason; a `dq_log` table tracks quality per run |
| Delta Lake | `MERGE` upserts, `CHECK` constraints, `OPTIMIZE`, `DESCRIBE HISTORY` |
| SQL | `03_gold_aggregates`: window functions (7-day moving average, running totals, `RANK`, share of total) |
| Data visualization | `04_visualize` (matplotlib) and `dashboard/dashboard_queries.sql` (AI/BI dashboard) |

## Tables produced (schema `workspace.nyc_taxi`)

| Layer | Table | Description |
| --- | --- | --- |
| Control | `etl_watermarks` | One row per load: latest pickup time loaded, rows, batch id |
| Bronze | `bronze_trips` | Raw trips + `_batch_id`, `_ingested_at`, `_source` |
| Silver | `silver_trips` | Clean, enriched, deduplicated trips with a `trip_id` key |
| Silver | `silver_trips_rejected` | Rows that failed validation, with `reject_reason` |
| Silver | `dq_log` | Rejected-row counts by rule, per run |
| Gold | `gold_daily_kpis` | Daily trips, revenue, averages, 7-day moving average, cumulative revenue |
| Gold | `gold_hourly_demand` | Trips by weekday and hour |
| Gold | `gold_top_routes` | Top 25 pickup to dropoff zip pairs |
| Gold | `gold_pickup_zip_summary` | Revenue and share of revenue per pickup zip |
| Gold | `gold_fare_band_mix` | Trip share by fare band |

## Data-quality rules

Missing timestamps · missing fare or distance · missing zip · non-positive fare · zero distance · dropoff before pickup · trip over 4 hours · distance over 100 miles · speed over 80 mph.

## How to run

1. Sign up for [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition).
2. Import this folder: **Workspace → Create → Git folder** (if it's in your GitHub), or **Workspace → Import** and upload the files.
3. Run the notebooks in order. Serverless compute attaches automatically.
   * `01_bronze_ingest`: to show incremental loading, run it three times with `load_until` = `2016-01-15`, then `2016-01-31`, then blank.
   * `02_silver_transform` → `03_gold_aggregates` → `04_visualize`
4. Optional, to orchestrate: **Jobs & Pipelines → Create → Job**, add tasks `01 → 02 → 03` as notebook tasks with dependencies, and schedule it daily.
5. Optional, for a dashboard: **Dashboards → Create dashboard**, add each query in `dashboard/dashboard_queries.sql` as a dataset, and pick the suggested chart.

The default catalog is `workspace` and the default schema is `nyc_taxi`. Change them in the `00_config` widgets (and the two `USE` lines in `03_gold_aggregates`).

## Screenshots

_Add screenshots of `04_visualize` charts, the job run graph and the dashboard to `docs/` and link them here._
