# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: analysis-ready tables
# MAGIC
# MAGIC Joins silver prices and weather per hour and builds small tables that answer concrete questions.
# MAGIC The logic lives in `src/energidata/gold.py`.
# MAGIC
# MAGIC | Output table | Grain | Question it answers |
# MAGIC |---|---|---|
# MAGIC | `gold_hourly` | one row per hour | Base table: price and weather side by side |
# MAGIC | `gold_price_by_hour_of_day` | one row per local hour (0-23) | When in the day is power cheapest or most expensive? |
# MAGIC | `gold_daily_price_weather` | one row per local day | Do cold days have higher prices? |
# MAGIC | `gold_most_expensive_hours` | top 20 hours | What were the price peaks, and what was the weather? |
# MAGIC
# MAGIC Example SQL queries on these tables are in `sql/gold_queries.sql`.

# COMMAND ----------

import os
import sys

# Make src/ importable. In a Git folder, the working directory is the notebook's own folder.
sys.path.insert(0, os.path.abspath("../src"))

from pyspark.sql import functions as F

from energidata.gold import build_hourly, daily_price_weather, most_expensive_hours, price_by_hour_of_day

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "energidata")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

spark.conf.set("spark.sql.session.timeZone", "UTC")


def table(name: str) -> str:
    return f"`{CATALOG}`.`{SCHEMA}`.`{name}`"


def write_table(df, name: str) -> None:
    """Full refresh, the same as bronze and silver."""
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table(name))

# COMMAND ----------

# The base table is written first; the other gold tables are built from the saved table.
write_table(build_hourly(spark.table(table("silver_prices")), spark.table(table("silver_weather"))), "gold_hourly")

hourly = spark.table(table("gold_hourly"))
write_table(price_by_hour_of_day(hourly), "gold_price_by_hour_of_day")
write_table(daily_price_weather(hourly), "gold_daily_price_weather")
write_table(most_expensive_hours(hourly, n=20), "gold_most_expensive_hours")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Coverage and post-conditions
# MAGIC `gold_hourly` only has hours where *both* sources are valid. The coverage numbers show how many hours
# MAGIC the join lost compared with each silver table.

# COMMAND ----------

coverage = spark.sql(f"""
    SELECT
        (SELECT COUNT(*) FROM {table('silver_prices')})  AS silver_price_hours,
        (SELECT COUNT(*) FROM {table('silver_weather')}) AS silver_weather_hours,
        (SELECT COUNT(*) FROM {table('gold_hourly')})    AS gold_hours
""")
display(coverage)

stats = hourly.agg(F.count("*").alias("rows"), F.countDistinct("hour_utc").alias("hours")).first()
assert stats.rows > 0, "gold_hourly is empty"
assert stats.rows == stats.hours, "gold_hourly has more than one row for some hours"
assert spark.table(table("gold_price_by_hour_of_day")).count() == 24, "expected one row per hour of day (0-23)"

print("Gold post-conditions passed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quick look

# COMMAND ----------

display(spark.table(table("gold_price_by_hour_of_day")).orderBy("local_hour"))

# COMMAND ----------

display(spark.table(table("gold_daily_price_weather")).orderBy("local_date"))

# COMMAND ----------

display(spark.table(table("gold_most_expensive_hours")).orderBy("price_rank"))
