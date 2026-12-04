# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingestion — Bronze
# MAGIC Loads the four sources **as-is** into Delta tables of the `bronze` schema.
# MAGIC
# MAGIC | Source | Type | Bronze table |
# MAGIC |---|---|---|
# MAGIC | BTS On-Time Performance | CSV (main) | `bts_flights` |
# MAGIC | OurAirports | CSV (reference) | `ourairports_airports` |
# MAGIC | BTS carrier lookup | CSV (reference) | `bts_carriers` |
# MAGIC | Open-Meteo Historical API | JSON API | `openmeteo_weather_hourly` |
# MAGIC
# MAGIC Rules: no transformation (all file columns read as STRING), append-only, every batch tagged with
# MAGIC `_ingestion_date`, `_source_file` / `_source_api` and `_batch_id`.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "skyops", "Catalog name")
dbutils.widgets.text("weather_start_date", "2026-01-01", "Weather start date")
dbutils.widgets.text("weather_end_date", "2026-01-31", "Weather end date")

CATALOG    = dbutils.widgets.get("catalog")
START_DATE = dbutils.widgets.get("weather_start_date")
END_DATE   = dbutils.widgets.get("weather_end_date")

LANDING  = f"/Volumes/{CATALOG}/bronze/raw_landing"
BATCH_ID = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

print(f"Catalog: {CATALOG} | Batch: {BATCH_ID}")
for folder in ["flights", "airports", "carriers"]:
    print(folder, [f.name for f in dbutils.fs.ls(f"{LANDING}/{folder}")])

# COMMAND ----------

def read_csv_raw(folder: str):
    """Read every CSV of a landing folder, all columns as STRING (no transformation)."""
    return (spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("multiLine", True)      # some text fields contain line breaks
            .option("quote", '"')
            .option("escape", '"')
            .csv(f"{LANDING}/{folder}/"))

def add_file_metadata(df):
    """Add the three technical columns for a file source."""
    return (df
            .withColumn("_ingestion_date", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_batch_id", F.lit(BATCH_ID)))

def write_bronze(df, table: str):
    full_name = f"{CATALOG}.bronze.{table}"
    df.write.format("delta").mode("append").saveAsTable(full_name)
    print(f"{full_name}: {df.count():,} rows appended")

# COMMAND ----------

# File sources
write_bronze(add_file_metadata(read_csv_raw("flights")),  "bts_flights")
write_bronze(add_file_metadata(read_csv_raw("airports")), "ourairports_airports")
write_bronze(add_file_metadata(read_csv_raw("carriers")), "bts_carriers")

# COMMAND ----------

# API source: hourly weather for the 20 busiest origin airports
import time
import requests
import pandas as pd

API_URL = "https://archive-api.open-meteo.com/v1/archive"
TOP_AIRPORTS = ["ORD", "ATL", "DEN", "DFW", "PHX", "LAX", "CLT", "MCO", "LAS", "SEA",
                "DCA", "SFO", "LGA", "MIA", "BOS", "EWR", "IAH", "DTW", "SLC", "FLL"]
HOURLY_VARS = "temperature_2m,precipitation,snowfall,wind_speed_10m,weather_code"

# Coordinates come from the airports table ingested above
coords = (spark.table(f"{CATALOG}.bronze.ourairports_airports")
          .filter(F.col("iata_code").isin(TOP_AIRPORTS))
          .select("iata_code", "latitude_deg", "longitude_deg")
          .dropDuplicates(["iata_code"])
          .collect())
print(f"Coordinates found for {len(coords)}/{len(TOP_AIRPORTS)} airports")

def fetch_weather(lat, lon, retries=3):
    params = {"latitude": lat, "longitude": lon,
              "start_date": START_DATE, "end_date": END_DATE,
              "hourly": HOURLY_VARS, "timezone": "auto"}   # local time, same as BTS schedules
    for attempt in range(retries):
        try:
            resp = requests.get(API_URL, params=params, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as e:
            if attempt == retries - 1:
                raise
            print(f"  retry {attempt + 1} after error: {e}")
            time.sleep(2 ** attempt)

frames = []
for row in coords:
    data = fetch_weather(row.latitude_deg, row.longitude_deg)
    pdf = pd.DataFrame(data["hourly"])
    pdf.insert(0, "iata_code", row.iata_code)
    pdf["timezone"] = data["timezone"]
    pdf["utc_offset_seconds"] = data["utc_offset_seconds"]
    frames.append(pdf)
    print(f"  {row.iata_code}: {len(pdf)} hourly rows ({data['timezone']})")
    time.sleep(0.5)   # be gentle with the free API

weather_df = (spark.createDataFrame(pd.concat(frames, ignore_index=True))
              .withColumn("_ingestion_date", F.current_timestamp())
              .withColumn("_source_api", F.lit(API_URL))
              .withColumn("_batch_id", F.lit(BATCH_ID)))

write_bronze(weather_df, "openmeteo_weather_hourly")

# COMMAND ----------

# Row count per batch
for t in ["bts_flights", "ourairports_airports", "bts_carriers", "openmeteo_weather_hourly"]:
    display(spark.sql(f"""
        SELECT '{t}' AS table_name, _batch_id, COUNT(*) AS row_count
        FROM {CATALOG}.bronze.{t}
        GROUP BY _batch_id
    """))
