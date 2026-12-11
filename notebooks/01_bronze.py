# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: ingest raw files as-is
# MAGIC
# MAGIC Reads the raw files from the Unity Catalog volume and writes them to Delta tables
# MAGIC **without cleaning or changing the data**.
# MAGIC
# MAGIC * Every source column is stored as `STRING`. Type casting happens in silver, where a bad
# MAGIC   value goes to quarantine instead of silently becoming `NULL` here.
# MAGIC * Two lineage columns are added: `source_file` (the full volume path) and `ingested_at`.
# MAGIC * Each run is a full refresh (overwrite). The whole dataset is about 17 000 rows, so this is
# MAGIC   simple and idempotent. Incremental loading (for example with Auto Loader) is listed under
# MAGIC   next steps in the README.
# MAGIC
# MAGIC | Input (volume) | Output table |
# MAGIC |---|---|
# MAGIC | `raw/prices/NO3/*.json`, one file per day | `bronze_prices` |
# MAGIC | `raw/weather/trondheim/*.csv`, one file per month | `bronze_weather` |

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "energidata")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"


def table(name: str) -> str:
    """Fully qualified table name, for example workspace.energidata.bronze_prices."""
    return f"`{CATALOG}`.`{SCHEMA}`.`{name}`"


def add_lineage(df: DataFrame) -> DataFrame:
    """Add the source file path and the ingestion time to every row.

    `_metadata.file_path` is the serverless-compatible way to get the file name
    (`input_file_name()` is not supported on serverless or Unity Catalog shared compute).
    """
    return df.withColumn("source_file", F.col("_metadata.file_path")).withColumn(
        "ingested_at", F.current_timestamp()
    )


def write_bronze(df: DataFrame, name: str) -> None:
    """Full refresh of a bronze Delta table."""
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table(name))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prices
# MAGIC Each file is a JSON array with one object per hour:
# MAGIC `{"NOK_per_kWh": 0.139, "EUR_per_kWh": 0.012, "EXR": 11.29, "time_start": "2025-03-30T00:00:00+01:00", "time_end": "..."}`.
# MAGIC The keys keep the source's original names here. Silver renames them.

# COMMAND ----------

PRICE_SCHEMA = StructType(
    [StructField(name, StringType()) for name in ("NOK_per_kWh", "EUR_per_kWh", "EXR", "time_start", "time_end")]
)

prices_raw = (
    spark.read.schema(PRICE_SCHEMA)
    .option("multiLine", True)  # each file is a single JSON array, not one object per line
    .option("mode", "FAILFAST")  # a malformed file should stop the run, not disappear
    .json(f"{VOLUME_PATH}/prices/NO3/*.json")
)

bronze_prices = add_lineage(prices_raw)
write_bronze(bronze_prices, "bronze_prices")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Weather
# MAGIC Open-Meteo CSV files start with a short location block before the actual data:
# MAGIC ```
# MAGIC latitude,longitude,elevation,utc_offset_seconds,timezone,timezone_abbreviation
# MAGIC 63.444637,10.366492,12.0,0,GMT,GMT
# MAGIC
# MAGIC time,temperature_2m (°C),precipitation (mm),wind_speed_10m (m/s),cloud_cover (%)
# MAGIC 2026-03-29T00:00,2.0,0.00,3.82,13
# MAGIC ```
# MAGIC Spark cannot skip a fixed number of lines, so every line is read with a 6-column schema
# MAGIC and the block is removed by its structure:
# MAGIC * the two location lines have 6 fields (data lines have 5), so `extra_field` is not null
# MAGIC * the column header line starts with `time`
# MAGIC
# MAGIC Data lines are **never** filtered on their content. A malformed value still reaches
# MAGIC silver, where it is quarantined.

# COMMAND ----------

WEATHER_COLUMNS = ["time", "temperature_2m", "precipitation", "wind_speed_10m", "cloud_cover"]
EXPECTED_HEADER = ["time", "temperature_2m (°C)", "precipitation (mm)", "wind_speed_10m (m/s)", "cloud_cover (%)"]

WEATHER_SCHEMA = StructType([StructField(name, StringType()) for name in WEATHER_COLUMNS + ["extra_field"]])

weather_lines = (
    spark.read.schema(WEATHER_SCHEMA)
    .option("header", False)
    .option("encoding", "UTF-8")
    .csv(f"{VOLUME_PATH}/weather/trondheim/*.csv")
    .withColumn("source_file", F.col("_metadata.file_path"))
)

# Schema drift guard: every file's header line must match exactly, including units.
# If Open-Meteo renames a column or changes a unit, the run fails here with a clear message.
headers = weather_lines.filter(F.col("time") == "time").select(*WEATHER_COLUMNS, "source_file").collect()
bad_headers = [row.source_file for row in headers if list(row)[:5] != EXPECTED_HEADER]
assert headers, "No weather header lines found. Are the CSV files uploaded?"
assert not bad_headers, f"Unexpected weather CSV header in: {bad_headers}"

# Structure guard: each file must have exactly 2 six-field lines (the location block).
# Anything else means the format changed, and filtering on extra_field would drop real data.
location_lines = weather_lines.filter(F.col("extra_field").isNotNull()).groupBy("source_file").count()
odd_files = [row.source_file for row in location_lines.collect() if row["count"] != 2]
assert location_lines.count() == len(headers), "Some weather files are missing the location block"
assert not odd_files, f"Unexpected number of 6-field lines in: {odd_files}"

weather_raw = weather_lines.filter(F.col("extra_field").isNull() & (F.col("time") != "time")).select(*WEATHER_COLUMNS)

bronze_weather = add_lineage(weather_raw)
write_bronze(bronze_weather, "bronze_weather")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC Fails the run if a table is empty, so a downstream job task never runs on missing data.

# COMMAND ----------

summary = spark.sql(f"""
    SELECT 'bronze_prices' AS table_name, COUNT(*) AS row_count, COUNT(DISTINCT source_file) AS file_count
    FROM {table('bronze_prices')}
    UNION ALL
    SELECT 'bronze_weather', COUNT(*), COUNT(DISTINCT source_file)
    FROM {table('bronze_weather')}
""")
display(summary)

for row in summary.collect():
    assert row.row_count > 0, f"{row.table_name} is empty"
