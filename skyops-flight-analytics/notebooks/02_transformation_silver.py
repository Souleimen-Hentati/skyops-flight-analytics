# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Transformation — Silver
# MAGIC Cleans, types, deduplicates and enriches the Bronze data. Silver tables are fully rebuilt on each run
# MAGIC (`overwrite`) from all Bronze batches, so the result is idempotent.
# MAGIC
# MAGIC | Rule | Implementation |
# MAGIC |---|---|
# MAGIC | Date key STRING → DATE | `1/1/2026 12:00:00 AM` → `2026-01-01` |
# MAGIC | Deduplication | keep the latest batch per business key |
# MAGIC | Missing amounts → 0.0 | the five delay-cause columns |
# MAGIC | Enrichment | origin-airport weather at the scheduled departure hour |
# MAGIC | Data quality | case/whitespace, `2400` times, missing tail numbers, airport missing from reference |

# COMMAND ----------

from pyspark.sql import functions as F, Window

dbutils.widgets.text("catalog", "skyops", "Catalog name")
CATALOG = dbutils.widgets.get("catalog")

def bronze(table):
    return spark.table(f"{CATALOG}.bronze.{table}")

def deduplicate(df, keys):
    """Keep the most recent version (latest ingested batch) of each business key."""
    w = Window.partitionBy(*keys).orderBy(F.col("_ingestion_date").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

def to_int(col):
    """'1.00' → 1 (cast through double: Spark rejects '1.00' → int directly)."""
    return F.col(col).cast("double").cast("int")

def hhmm(col):
    """Normalise an hhmm time: '941' → '0941', '2400' → '0000'."""
    c = F.lpad(F.trim(F.col(col)), 4, "0")
    return F.when(c == "2400", F.lit("0000")).otherwise(c)

def write_silver(df, table):
    full_name = f"{CATALOG}.silver.{table}"
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").saveAsTable(full_name))
    print(f"{full_name}: {spark.table(full_name).count():,} rows")

# COMMAND ----------

# Carriers
carriers = (
    deduplicate(bronze("bts_carriers").withColumn("Code", F.upper(F.trim("Code"))), ["Code"])
    .select(F.col("Code").alias("carrier_code"),
            F.trim("Description").alias("carrier_name"))
)
write_silver(carriers, "carriers")

# COMMAND ----------

# Flights: cleaning, typing, deduplication
flights_raw = bronze("bts_flights")

# Normalise case and whitespace on codes
for c in ["OP_UNIQUE_CARRIER", "ORIGIN", "DEST", "TAIL_NUM"]:
    flights_raw = flights_raw.withColumn(c, F.upper(F.trim(F.col(c))))

flights_dedup = deduplicate(
    flights_raw,
    ["FL_DATE", "OP_UNIQUE_CARRIER", "OP_CARRIER_FL_NUM", "ORIGIN", "DEST", "CRS_DEP_TIME"]
)

DELAY_CAUSES = {
    "CARRIER_DELAY": "carrier_delay_min",
    "WEATHER_DELAY": "weather_delay_min",
    "NAS_DELAY": "nas_delay_min",
    "SECURITY_DELAY": "security_delay_min",
    "LATE_AIRCRAFT_DELAY": "late_aircraft_delay_min",
}

flights = (
    flights_dedup.select(
        # Date key: STRING → DATE
        F.to_date("FL_DATE", "M/d/yyyy h:mm:ss a").alias("flight_date"),
        # Carrier and flight
        F.col("OP_UNIQUE_CARRIER").alias("carrier_code"),
        to_int("OP_CARRIER_AIRLINE_ID").alias("carrier_dot_id"),
        F.col("OP_CARRIER_FL_NUM").alias("flight_number"),
        F.coalesce(F.col("TAIL_NUM"), F.lit("UNKNOWN")).alias("tail_number"),
        # Route
        F.col("ORIGIN").alias("origin_airport"),
        F.col("DEST").alias("dest_airport"),
        # Schedule (local time, hhmm)
        hhmm("CRS_DEP_TIME").alias("crs_dep_time"),
        hhmm("DEP_TIME").alias("dep_time"),
        hhmm("CRS_ARR_TIME").alias("crs_arr_time"),
        hhmm("ARR_TIME").alias("arr_time"),
        F.col("DEP_TIME_BLK").alias("dep_time_block"),
        # Performance (NULL for cancelled flights, on purpose)
        F.col("DEP_DELAY").cast("double").alias("dep_delay_min"),
        F.col("ARR_DELAY").cast("double").alias("arr_delay_min"),
        to_int("DEP_DEL15").alias("is_dep_delayed_15"),
        to_int("ARR_DEL15").alias("is_arr_delayed_15"),
        F.col("TAXI_OUT").cast("double").alias("taxi_out_min"),
        F.col("TAXI_IN").cast("double").alias("taxi_in_min"),
        F.col("CRS_ELAPSED_TIME").cast("double").alias("crs_elapsed_min"),
        F.col("ACTUAL_ELAPSED_TIME").cast("double").alias("actual_elapsed_min"),
        F.col("AIR_TIME").cast("double").alias("air_time_min"),
        F.col("DISTANCE").cast("double").alias("distance_miles"),
        # Cancellations and diversions
        to_int("CANCELLED").alias("is_cancelled"),
        to_int("DIVERTED").alias("is_diverted"),
        F.col("CANCELLATION_CODE").alias("cancellation_code"),
        # Delay causes: NULL → 0.0
        *[F.coalesce(F.col(src).cast("double"), F.lit(0.0)).alias(dst)
          for src, dst in DELAY_CAUSES.items()],
    )
    .withColumn("dep_hour", F.substring("crs_dep_time", 1, 2).cast("int"))
    .withColumn("cancellation_reason",
        F.when(F.col("cancellation_code") == "A", "Carrier")
         .when(F.col("cancellation_code") == "B", "Weather")
         .when(F.col("cancellation_code") == "C", "National Air System")
         .when(F.col("cancellation_code") == "D", "Security"))
)

# COMMAND ----------

# Airports: every airport used by flights (left join keeps those missing from the reference)
origin = flights_dedup.select(
    F.col("ORIGIN").alias("iata_code"), to_int("ORIGIN_AIRPORT_ID").alias("dot_airport_id"),
    F.col("ORIGIN_CITY_NAME").alias("city_name"), F.col("ORIGIN_STATE_ABR").alias("state_code"),
    F.col("ORIGIN_STATE_NM").alias("state_name"))
dest = flights_dedup.select(
    F.col("DEST").alias("iata_code"), to_int("DEST_AIRPORT_ID").alias("dot_airport_id"),
    F.col("DEST_CITY_NAME").alias("city_name"), F.col("DEST_STATE_ABR").alias("state_code"),
    F.col("DEST_STATE_NM").alias("state_name"))
used_airports = origin.union(dest).dropDuplicates(["iata_code"])

reference = (
    deduplicate(bronze("ourairports_airports")
                .filter(F.col("iata_code").isNotNull())
                .withColumn("iata_code", F.upper(F.trim("iata_code"))), ["iata_code"])
    .select("iata_code",
            F.col("name").alias("airport_name"),
            F.col("latitude_deg").cast("double").alias("latitude"),
            F.col("longitude_deg").cast("double").alias("longitude"),
            F.col("elevation_ft").cast("double").cast("int").alias("elevation_ft"),
            F.col("type").alias("airport_type"))
)

airports = (
    used_airports.join(reference, "iata_code", "left")
    .withColumn("is_in_reference", F.col("airport_name").isNotNull())
    .withColumn("airport_name",
                F.coalesce("airport_name", F.concat(F.col("iata_code"), F.lit(" (not in reference)"))))
)
write_silver(airports, "airports")
display(airports.filter(~F.col("is_in_reference")))

# COMMAND ----------

# Weather
weather = (
    deduplicate(bronze("openmeteo_weather_hourly"), ["iata_code", "time"])
    .withColumn("weather_ts", F.to_timestamp("time", "yyyy-MM-dd'T'HH:mm"))
    .withColumn("weather_code", F.col("weather_code").cast("int"))
    .select(
        "iata_code", "weather_ts",
        F.to_date("weather_ts").alias("weather_date"),
        F.hour("weather_ts").alias("weather_hour"),
        F.col("temperature_2m").cast("double").alias("temperature_c"),
        F.col("precipitation").cast("double").alias("precipitation_mm"),
        F.col("snowfall").cast("double").alias("snowfall_cm"),
        F.col("wind_speed_10m").cast("double").alias("wind_speed_kmh"),
        "weather_code",
        # WMO weather codes → readable category
        F.when(F.col("weather_code") == 0, "Clear")
         .when(F.col("weather_code").between(1, 3), "Cloudy")
         .when(F.col("weather_code").isin(45, 48), "Fog")
         .when(F.col("weather_code").between(51, 57), "Drizzle")
         .when(F.col("weather_code").between(61, 67), "Rain")
         .when(F.col("weather_code").between(71, 77), "Snow")
         .when(F.col("weather_code").between(80, 82), "Rain showers")
         .when(F.col("weather_code").between(85, 86), "Snow showers")
         .when(F.col("weather_code").between(95, 99), "Thunderstorm")
         .otherwise("Unknown").alias("weather_condition"),
        "timezone",
    )
)
write_silver(weather, "weather_hourly")

# COMMAND ----------

# Enrichment: flights + origin weather at the scheduled departure hour
w = weather.select(
    F.col("iata_code").alias("w_iata"), "weather_date", "weather_hour",
    "temperature_c", "precipitation_mm", "snowfall_cm", "wind_speed_kmh",
    "weather_code", "weather_condition")

flights_enriched = (
    flights.join(w,
                 (flights.origin_airport == w.w_iata) &
                 (flights.flight_date == w.weather_date) &
                 (flights.dep_hour == w.weather_hour),
                 "left")
    .drop("w_iata", "weather_date", "weather_hour")
    .withColumn("has_origin_weather", F.col("temperature_c").isNotNull())
)
write_silver(flights_enriched, "flights")

# COMMAND ----------

# Data quality report
b = bronze("bts_flights")
s = spark.table(f"{CATALOG}.silver.flights")

report = [
    ("Bronze rows (all batches)",               b.count()),
    ("Silver rows after deduplication",         s.count()),
    ("Duplicates removed",                      b.count() - s.count()),
    ("Delay-cause NULLs replaced by 0.0",       b.filter(F.col("CARRIER_DELAY").isNull()).count()),
    ("Times '2400' normalised (dep + arr)",     b.filter((F.col("DEP_TIME") == "2400") | (F.col("ARR_TIME") == "2400")).count()),
    ("Missing tail numbers → UNKNOWN",          s.filter(F.col("tail_number") == "UNKNOWN").count()),
    ("Airports missing from reference",         spark.table(f"{CATALOG}.silver.airports").filter(~F.col("is_in_reference")).count()),
    ("Flights enriched with origin weather",    s.filter("has_origin_weather").count()),
]
display(spark.createDataFrame(report, ["check", "value"]))
