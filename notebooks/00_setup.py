# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC
# MAGIC Creates the Unity Catalog objects the pipeline needs. It is safe to run more than once.
# MAGIC
# MAGIC | Object | Default name | Purpose |
# MAGIC |---|---|---|
# MAGIC | Schema | `workspace.energidata` | Holds all bronze, silver and gold tables |
# MAGIC | Volume | `workspace.energidata.raw` | Landing zone for the raw files from `scripts/download_data.py` |
# MAGIC
# MAGIC Run this once, then upload the contents of the local `data/raw/` folder into the volume
# MAGIC (see the README for how).

# COMMAND ----------

# Parameters. Free Edition comes with a catalog called `workspace`.
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "energidata")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}` COMMENT 'NO3 electricity prices and weather, medallion pipeline'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.raw COMMENT 'Raw source files, uploaded unchanged'")

# Create the same folder layout as the local data/raw/ folder, so the upload is a straight copy.
for folder in ("prices/NO3", "weather/trondheim"):
    dbutils.fs.mkdirs(f"{VOLUME_PATH}/{folder}")

print(f"Ready. Upload raw files to: {VOLUME_PATH}")
display(dbutils.fs.ls(VOLUME_PATH))
