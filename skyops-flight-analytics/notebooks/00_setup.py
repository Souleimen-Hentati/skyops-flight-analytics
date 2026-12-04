# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup — Unity Catalog
# MAGIC Creates the catalog, the Medallion schemas (`bronze`, `silver`, `gold`) and the `raw_landing` volume
# MAGIC with one sub-folder per source. Run once before the pipeline.

# COMMAND ----------

# Project parameters — change the catalog name from the widget, not in the code
dbutils.widgets.text("catalog", "skyops", "Catalog name")

CATALOG = dbutils.widgets.get("catalog")
SCHEMAS = {
    "bronze": "Raw data ingested as-is from sources",
    "silver": "Cleaned, deduplicated and enriched data",
    "gold":   "Star schema for analytics and BI",
}
VOLUME = "raw_landing"

print(f"Catalog: {CATALOG}")

# COMMAND ----------

spark.sql(f"""
    CREATE CATALOG IF NOT EXISTS {CATALOG}
    COMMENT 'SkyOps - Flight performance analytics platform'
""")

for schema, comment in SCHEMAS.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema} COMMENT '{comment}'")

spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.{VOLUME}
    COMMENT 'Landing zone for source files'
""")

print("Setup complete")

# COMMAND ----------

# One landing folder per source
base_path = f"/Volumes/{CATALOG}/bronze/{VOLUME}"
for folder in ["flights", "airports", "carriers"]:
    dbutils.fs.mkdirs(f"{base_path}/{folder}")

display(dbutils.fs.ls(base_path))

# COMMAND ----------

# MAGIC %md
# MAGIC Upload the source files into the volume (Catalog Explorer → Upload to this volume):
# MAGIC - `flights/`  ← `T_ONTIME_REPORTING.csv` (BTS On-Time Performance)
# MAGIC - `airports/` ← `airports.csv` (OurAirports)
# MAGIC - `carriers/` ← `L_UNIQUE_CARRIERS.csv` (BTS carrier lookup)

# COMMAND ----------

# Verify uploads
for folder in ["flights", "airports", "carriers"]:
    for f in dbutils.fs.ls(f"{base_path}/{folder}"):
        print(f"{folder:10} {f.name:35} {f.size/1024/1024:8.1f} MB")
