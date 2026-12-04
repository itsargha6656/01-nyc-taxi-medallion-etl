# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: incremental ingestion with a high-watermark
# MAGIC
# MAGIC Loads only **new** taxi trips from the source into `bronze_trips`, stamped with batch metadata.
# MAGIC
# MAGIC * A control table `etl_watermarks` remembers the latest pickup time already loaded.
# MAGIC * Each run reads only rows newer than that watermark, so re-running does not duplicate data.
# MAGIC * The `load_until` widget lets you simulate daily loads: run once with `2016-01-15`, then again with `2016-01-31`, then blank to load the rest.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import uuid
from pyspark.sql import functions as F

dbutils.widgets.text("load_until", "", "Load trips up to (YYYY-MM-DD, blank = all)")
LOAD_UNTIL = dbutils.widgets.get("load_until").strip()
SOURCE_NAME = "nyctaxi_trips"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {t('etl_watermarks')} (
  source_name    STRING,
  high_watermark TIMESTAMP,
  rows_loaded    BIGINT,
  batch_id       STRING,
  updated_at     TIMESTAMP
) COMMENT 'One row per bronze load: the latest source timestamp loaded so far'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read only the new slice of the source

# COMMAND ----------

watermark = (
    spark.table(t("etl_watermarks"))
    .filter(F.col("source_name") == SOURCE_NAME)
    .agg(F.max("high_watermark").alias("wm"))
    .first()["wm"]
)
print(f"Current watermark: {watermark}")

new_rows = spark.read.table(SOURCE_TABLE)
if watermark is not None:
    new_rows = new_rows.filter(F.col("tpep_pickup_datetime") > F.lit(watermark))
if LOAD_UNTIL:
    new_rows = new_rows.filter(F.to_date("tpep_pickup_datetime") <= F.lit(LOAD_UNTIL).cast("date"))

batch_id = str(uuid.uuid4())
bronze_batch = (
    new_rows
    .withColumn("_batch_id", F.lit(batch_id))
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source", F.lit(SOURCE_TABLE))
)

stats = bronze_batch.agg(F.count("*").alias("rows"), F.max("tpep_pickup_datetime").alias("max_pickup")).first()
print(f"New rows found: {stats['rows']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Append to bronze and move the watermark forward

# COMMAND ----------

if stats["rows"] == 0:
    dbutils.notebook.exit("No new rows to load")

(bronze_batch.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable(t("bronze_trips")))

(spark.createDataFrame(
        [(SOURCE_NAME, stats["max_pickup"], stats["rows"], batch_id)],
        "source_name string, high_watermark timestamp, rows_loaded bigint, batch_id string")
    .withColumn("updated_at", F.current_timestamp())
    .write.mode("append").saveAsTable(t("etl_watermarks")))

print(f"Loaded {stats['rows']} rows in batch {batch_id}; watermark is now {stats['max_pickup']}")

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {t('etl_watermarks')} ORDER BY updated_at"))
