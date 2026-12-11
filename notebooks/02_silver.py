# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: clean, standardise and validate
# MAGIC
# MAGIC The transformation logic lives in `src/energidata/` (unit tested with pytest). This notebook only
# MAGIC reads bronze, calls that logic, writes the results and checks them.
# MAGIC
# MAGIC **Steps for both sources**
# MAGIC 1. **Standardise.** Parse timestamps to UTC, cast text to numbers, rename columns to snake_case.
# MAGIC 2. **Deduplicate.** Drop exact duplicates. If the same hour has *different* values, quarantine all of them.
# MAGIC 3. **Validate.** Apply the row-level rules in `energidata/quality.py`.
# MAGIC 4. **Split.** Valid rows go to the silver table. Failing rows, and hours with no row at all, go to quarantine.
# MAGIC
# MAGIC **Time zones.** `hour_utc` is the canonical, unambiguous time used for joins.
# MAGIC `local_date` / `local_hour` (Europe/Oslo) are derived from it for reporting, so daylight saving time
# MAGIC is handled correctly: on the autumn DST day local hour 2 appears twice, for two different UTC hours.
# MAGIC
# MAGIC | Input | Output |
# MAGIC |---|---|
# MAGIC | `bronze_prices`, `bronze_weather` | `silver_prices`, `silver_weather`, `silver_quarantine` |

# COMMAND ----------

import os
import sys

# Make src/ importable. In a Git folder, the working directory is the notebook's own folder.
sys.path.insert(0, os.path.abspath("../src"))

from pyspark.sql import functions as F

from energidata.silver import build_silver_prices, build_silver_weather

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "energidata")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

# If more than this share of rows is quarantined, something is wrong with the source or the
# upload, and the run should stop instead of publishing a half-empty silver table.
MAX_QUARANTINE_SHARE = 0.05

# All timestamp logic assumes a UTC session (checked again inside the silver functions).
spark.conf.set("spark.sql.session.timeZone", "UTC")


def table(name: str) -> str:
    return f"`{CATALOG}`.`{SCHEMA}`.`{name}`"


def write_table(df, name: str) -> None:
    """Full refresh, the same as bronze."""
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table(name))

# COMMAND ----------

prices = build_silver_prices(spark.table(table("bronze_prices")))
weather = build_silver_weather(spark.table(table("bronze_weather")))

write_table(prices.valid, "silver_prices")
write_table(weather.valid, "silver_weather")
write_table(
    prices.quarantine.unionByName(weather.quarantine).withColumn("quarantined_at", F.current_timestamp()),
    "silver_quarantine",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data quality summary
# MAGIC Every bronze row ends up in exactly one place: silver, quarantine, or removed as an exact duplicate.

# COMMAND ----------

summary = spark.sql(f"""
    WITH bronze AS (
        SELECT 'prices' AS source, COUNT(*) AS bronze_rows FROM {table('bronze_prices')}
        UNION ALL
        SELECT 'weather', COUNT(*) FROM {table('bronze_weather')}
    ),
    silver AS (
        SELECT 'prices' AS source, COUNT(*) AS silver_rows FROM {table('silver_prices')}
        UNION ALL
        SELECT 'weather', COUNT(*) FROM {table('silver_weather')}
    ),
    quarantine AS (
        SELECT source,
               COUNT_IF(NOT array_contains(dq_errors, 'missing_hour')) AS quarantined_rows,
               COUNT_IF(array_contains(dq_errors, 'missing_hour'))     AS missing_hours
        FROM {table('silver_quarantine')}
        GROUP BY source
    )
    SELECT b.source,
           b.bronze_rows,
           s.silver_rows,
           COALESCE(q.quarantined_rows, 0)                                        AS quarantined_rows,
           b.bronze_rows - s.silver_rows - COALESCE(q.quarantined_rows, 0)        AS exact_duplicates_removed,
           COALESCE(q.missing_hours, 0)                                           AS missing_hours
    FROM bronze b
    JOIN silver s USING (source)
    LEFT JOIN quarantine q USING (source)
    ORDER BY b.source
""")
display(summary)

# COMMAND ----------

# Quarantine reasons, for a quick look at what was rejected and why.
display(
    spark.table(table("silver_quarantine"))
    .select("source", F.explode("dq_errors").alias("reason"))
    .groupBy("source", "reason")
    .count()
    .orderBy("source", "reason")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Post-conditions
# MAGIC These stop the run (and a job) if silver is not fit for gold.

# COMMAND ----------

for name in ("silver_prices", "silver_weather"):
    stats = spark.table(table(name)).agg(
        F.count("*").alias("rows"), F.countDistinct("hour_utc").alias("hours")
    ).first()
    assert stats.rows > 0, f"{name} is empty"
    assert stats.rows == stats.hours, f"{name} has {stats.rows - stats.hours} hours with more than one row"

for row in summary.collect():
    share = row.quarantined_rows / row.bronze_rows
    assert share <= MAX_QUARANTINE_SHARE, (
        f"{row.source}: {share:.1%} of rows quarantined (limit {MAX_QUARANTINE_SHARE:.0%}). "
        "Inspect silver_quarantine before continuing."
    )

print("Silver post-conditions passed.")
