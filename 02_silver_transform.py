# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: clean, validate, enrich and MERGE
# MAGIC
# MAGIC * Builds a deterministic `trip_id` so the same trip is never stored twice.
# MAGIC * Adds derived columns (duration, speed, fare per mile, time features, fare band).
# MAGIC * Applies data-quality rules; failing rows go to `silver_trips_rejected` **with the reason**.
# MAGIC * Upserts valid rows into `silver_trips` with a Delta `MERGE`, so the notebook is safe to re-run.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window

bronze = spark.table(t("bronze_trips"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Enrich

# COMMAND ----------

duration_min = (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60

enriched = (
    bronze
    .withColumn("trip_id", F.sha2(F.concat_ws(
        "|", "tpep_pickup_datetime", "tpep_dropoff_datetime", "pickup_zip",
        "dropoff_zip", "trip_distance", "fare_amount"), 256))
    .withColumn("trip_duration_min", F.round(duration_min, 2))
    .withColumn("avg_speed_mph", F.when(duration_min > 0, F.round(F.col("trip_distance") / (duration_min / 60), 2)))
    .withColumn("fare_per_mile", F.when(F.col("trip_distance") > 0, F.round(F.col("fare_amount") / F.col("trip_distance"), 2)))
    .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
    .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
    .withColumn("pickup_day_of_week", F.date_format("tpep_pickup_datetime", "E"))
    .withColumn("pickup_day_num", F.dayofweek("tpep_pickup_datetime"))      # 1 = Sunday
    .withColumn("is_weekend", F.dayofweek("tpep_pickup_datetime").isin(1, 7))
    .withColumn("fare_band",
        F.when(F.col("fare_amount") < 10, "1. Under $10")
         .when(F.col("fare_amount") < 20, "2. $10-20")
         .when(F.col("fare_amount") < 40, "3. $20-40")
         .otherwise("4. $40+"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data-quality rules
# MAGIC The first rule a row fails becomes its `reject_reason`. Rows with no reason are valid.

# COMMAND ----------

reject_reason = (
    F.when(F.col("tpep_pickup_datetime").isNull() | F.col("tpep_dropoff_datetime").isNull(), "missing timestamp")
     .when(F.col("fare_amount").isNull() | F.col("trip_distance").isNull(), "missing fare or distance")
     .when(F.col("pickup_zip").isNull() | F.col("dropoff_zip").isNull(), "missing zip code")
     .when(F.col("fare_amount") <= 0, "non-positive fare")
     .when(F.col("trip_distance") <= 0, "zero distance")
     .when(F.col("trip_duration_min") <= 0, "dropoff before pickup")
     .when(F.col("trip_duration_min") > 240, "trip longer than 4 hours")
     .when(F.col("trip_distance") > 100, "distance over 100 miles")
     .when(F.col("avg_speed_mph") > 80, "impossible speed")
)

checked = enriched.withColumn("reject_reason", reject_reason)
valid = checked.filter(F.col("reject_reason").isNull()).drop("reject_reason")
rejected = checked.filter(F.col("reject_reason").isNotNull())

# keep one row per trip: the most recently ingested copy
latest_first = Window.partitionBy("trip_id").orderBy(F.col("_ingested_at").desc())
valid = (valid.withColumn("_rn", F.row_number().over(latest_first))
              .filter("_rn = 1").drop("_rn")
              .withColumn("_updated_at", F.current_timestamp()))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write rejected rows and MERGE valid rows

# COMMAND ----------

(rejected.withColumn("_rejected_at", F.current_timestamp())
    .write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(t("silver_trips_rejected")))

if not spark.catalog.tableExists(t("silver_trips")):
    valid.write.format("delta").saveAsTable(t("silver_trips"))
    # table-level guarantees: Delta will refuse any future write that breaks these
    spark.sql(f"ALTER TABLE {t('silver_trips')} ADD CONSTRAINT positive_fare CHECK (fare_amount > 0)")
    spark.sql(f"ALTER TABLE {t('silver_trips')} ADD CONSTRAINT positive_distance CHECK (trip_distance > 0)")
    print("Created silver_trips")
else:
    (DeltaTable.forName(spark, t("silver_trips")).alias("t")
        .merge(valid.alias("s"), "t.trip_id = s.trip_id")
        .whenMatchedUpdateAll(condition="s._ingested_at > t._ingested_at")
        .whenNotMatchedInsertAll()
        .execute())
    print("Merged into silver_trips")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data-quality report
# MAGIC Logged to `dq_log` on every run so quality can be tracked over time.

# COMMAND ----------

total = checked.count()
n_rejected = rejected.count()
dq = (rejected.groupBy("reject_reason").count()
      .withColumn("total_rows", F.lit(total))
      .withColumn("pct_of_total", F.round(F.col("count") / F.lit(total) * 100, 2))
      .withColumn("checked_at", F.current_timestamp()))
dq.write.mode("append").saveAsTable(t("dq_log"))

print(f"Rows checked: {total} | valid: {total - n_rejected} | rejected: {n_rejected} "
      f"({(n_rejected / total * 100) if total else 0:.2f}%)")
display(dq.orderBy(F.col("count").desc()))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Delta housekeeping and history

# COMMAND ----------

spark.sql(f"OPTIMIZE {t('silver_trips')}")
display(spark.sql(f"DESCRIBE HISTORY {t('silver_trips')}").select("version", "timestamp", "operation", "operationMetrics"))
