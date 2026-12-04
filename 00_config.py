# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Config
# MAGIC Shared settings for the NYC Taxi medallion project. Every other notebook runs this one first with `%run ./00_config`.
# MAGIC
# MAGIC | Setting | Default | Notes |
# MAGIC | --- | --- | --- |
# MAGIC | `catalog` | `workspace` | The default catalog in Databricks Free Edition |
# MAGIC | `schema` | `nyc_taxi` | Created automatically if it does not exist |
# MAGIC | `source_table` | `samples.nyctaxi.trips` | Built-in sample dataset, no download needed |

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("schema", "nyc_taxi", "Schema")
dbutils.widgets.text("source_table", "samples.nyctaxi.trips", "Source table")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
SOURCE_TABLE = dbutils.widgets.get("source_table")


def t(name: str) -> str:
    """Fully qualified name for a table in this project's schema."""
    return f"{CATALOG}.{SCHEMA}.{name}"


spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA} COMMENT 'NYC Taxi medallion ETL portfolio project'")
print(f"Using {CATALOG}.{SCHEMA}, reading from {SOURCE_TABLE}")
