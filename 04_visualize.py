# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Visualize the gold layer
# MAGIC
# MAGIC Four charts built with matplotlib from the gold tables. Screenshot them for your README.
# MAGIC For an interactive version, build an AI/BI dashboard from `dashboard/dashboard_queries.sql`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import matplotlib.pyplot as plt

daily = spark.table(t("gold_daily_kpis")).orderBy("pickup_date").toPandas()
hourly = spark.table(t("gold_hourly_demand")).toPandas()
routes = spark.table(t("gold_top_routes")).orderBy("route_rank").limit(10).toPandas()
bands = spark.table(t("gold_fare_band_mix")).orderBy("fare_band").toPandas()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Daily trips with 7-day moving average

# COMMAND ----------

fig, ax = plt.subplots(figsize=(11, 4))
ax.plot(daily["pickup_date"], daily["trips"], color="#9ab3d5", label="Daily trips")
ax.plot(daily["pickup_date"], daily["trips_7d_avg"], color="#1f4e8c", linewidth=2.5, label="7-day average")
ax.set_title("Daily taxi trips")
ax.set_ylabel("Trips")
ax.legend(frameon=False)
ax.spines[["top", "right"]].set_visible(False)
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### When is demand highest? (weekday x hour heatmap)

# COMMAND ----------

day_order = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
grid = (hourly.pivot_table(index="pickup_day_of_week", columns="pickup_hour", values="trips", aggfunc="sum")
              .reindex(day_order).reindex(columns=range(24)).fillna(0))

fig, ax = plt.subplots(figsize=(11, 3.6))
im = ax.imshow(grid.values, aspect="auto", cmap="Blues")
ax.set_yticks(range(len(grid.index)), grid.index)
ax.set_xticks(range(0, 24, 2), range(0, 24, 2))
ax.set_xlabel("Hour of day")
ax.set_title("Trips by weekday and hour")
fig.colorbar(im, ax=ax, label="Trips")
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Top 10 routes

# COMMAND ----------

labels = routes["pickup_zip"].astype(str) + " → " + routes["dropoff_zip"].astype(str)
fig, ax = plt.subplots(figsize=(9, 4.5))
ax.barh(labels[::-1], routes["trips"][::-1], color="#1f4e8c")
ax.set_title("Top 10 pickup → dropoff routes")
ax.set_xlabel("Trips")
ax.spines[["top", "right"]].set_visible(False)
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Fare band mix

# COMMAND ----------

fig, ax = plt.subplots(figsize=(7, 3.8))
ax.bar(bands["fare_band"].str[3:], bands["pct_of_trips"], color="#1f4e8c")
for i, v in enumerate(bands["pct_of_trips"]):
    ax.text(i, v + 0.8, f"{v:.0f}%", ha="center")
ax.set_title("Share of trips by fare band")
ax.set_ylabel("% of trips")
ax.spines[["top", "right"]].set_visible(False)
plt.tight_layout()
plt.show()
