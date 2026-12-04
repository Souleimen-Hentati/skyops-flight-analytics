# Databricks notebook source
# 00 · Setup — Unity Catalog


dbutils.widgets.text("catalog", "skyops", "Catalog name")

CATALOG = dbutils.widgets.get("catalog")
SCHEMAS = {
    "bronze": "Raw data ingested as-is from sources",
    "silver": "Cleaned, deduplicated and enriched data",
    "gold":   "Star schema for analytics and BI",
}
VOLUME = "raw_landing"

print(f"Catalog: {CATALOG}")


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


base_path = f"/Volumes/{CATALOG}/bronze/{VOLUME}"
for folder in ["flights", "airports", "carriers"]:
    dbutils.fs.mkdirs(f"{base_path}/{folder}")

display(dbutils.fs.ls(base_path))


for folder in ["flights", "airports", "carriers"]:
    for f in dbutils.fs.ls(f"{base_path}/{folder}"):
        print(f"{folder:10} {f.name:35} {f.size/1024/1024:8.1f} MB")
