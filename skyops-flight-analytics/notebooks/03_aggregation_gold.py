# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Aggregation — Gold
# MAGIC Builds the star schema (one fact, three dimensions) plus a daily aggregate for dashboards.
# MAGIC
# MAGIC - Integer **surrogate keys** independent of business codes (BTS codes can be reused over time)
# MAGIC - An **Unknown member** (key `-1`) in every dimension so no fact row is ever lost
# MAGIC - Declared **PRIMARY KEY / FOREIGN KEY** constraints in Unity Catalog
# MAGIC - **Liquid Clustering** on the fact table, then `OPTIMIZE` and column statistics
# MAGIC
# MAGIC Tables are created once with explicit DDL; each run only replaces the data (`INSERT OVERWRITE`),
# MAGIC which keeps the schema and constraints intact.

# COMMAND ----------

dbutils.widgets.text("catalog", "skyops", "Catalog name")
CATALOG = dbutils.widgets.get("catalog")
G = f"{CATALOG}.gold"
S = f"{CATALOG}.silver"

def run(sql):
    spark.sql(sql)

print(f"Gold schema: {G}")

# COMMAND ----------

# DDL with constraints
run(f"""
CREATE TABLE IF NOT EXISTS {G}.dim_date (
    date_key        DATE     NOT NULL COMMENT 'Calendar date (YYYY-MM-DD)',
    date_int        INT      COMMENT 'Date as YYYYMMDD integer',
    year            INT,
    quarter         INT,
    month           INT,
    month_name      STRING,
    day_of_month    INT,
    day_of_week     INT      COMMENT '1 = Monday ... 7 = Sunday',
    day_name        STRING,
    week_of_year    INT,
    is_weekend      BOOLEAN,
    is_us_holiday   BOOLEAN,
    CONSTRAINT pk_dim_date PRIMARY KEY (date_key)
) COMMENT 'Calendar dimension'
""")

run(f"""
CREATE TABLE IF NOT EXISTS {G}.dim_airline (
    airline_key     INT      NOT NULL COMMENT 'Surrogate key (-1 = Unknown)',
    carrier_code    STRING   COMMENT 'BTS unique carrier code',
    carrier_name    STRING,
    carrier_dot_id  INT      COMMENT 'US DOT airline identifier',
    CONSTRAINT pk_dim_airline PRIMARY KEY (airline_key)
) COMMENT 'Airline dimension'
""")

run(f"""
CREATE TABLE IF NOT EXISTS {G}.dim_airport (
    airport_key           INT     NOT NULL COMMENT 'Surrogate key (-1 = Unknown)',
    iata_code             STRING,
    airport_name          STRING,
    city_name             STRING,
    state_code            STRING,
    state_name            STRING,
    latitude              DOUBLE,
    longitude             DOUBLE,
    elevation_ft          INT,
    is_in_reference       BOOLEAN COMMENT 'Found in OurAirports reference data',
    has_weather_coverage  BOOLEAN COMMENT 'Hourly weather available (top-20 airports)',
    CONSTRAINT pk_dim_airport PRIMARY KEY (airport_key)
) COMMENT 'Airport dimension (role-playing: origin and destination)'
""")

run(f"""
CREATE TABLE IF NOT EXISTS {G}.fact_flights (
    flight_id                 STRING  NOT NULL COMMENT 'Hash of the business key',
    date_key                  DATE    NOT NULL,
    airline_key               INT     NOT NULL,
    origin_airport_key        INT     NOT NULL,
    dest_airport_key          INT     NOT NULL,
    flight_number             STRING,
    tail_number               STRING,
    crs_dep_time              STRING  COMMENT 'Scheduled departure, local hhmm',
    dep_hour                  INT,
    dep_time_block            STRING,
    dep_delay_min             DOUBLE,
    arr_delay_min             DOUBLE,
    is_dep_delayed_15         INT,
    is_arr_delayed_15         INT,
    is_cancelled              INT,
    is_diverted               INT,
    cancellation_reason       STRING,
    taxi_out_min              DOUBLE,
    taxi_in_min               DOUBLE,
    air_time_min              DOUBLE,
    distance_miles            DOUBLE,
    carrier_delay_min         DOUBLE,
    weather_delay_min         DOUBLE,
    nas_delay_min             DOUBLE,
    security_delay_min        DOUBLE,
    late_aircraft_delay_min   DOUBLE,
    temperature_c             DOUBLE  COMMENT 'Origin weather at scheduled departure hour',
    precipitation_mm          DOUBLE,
    snowfall_cm               DOUBLE,
    wind_speed_kmh            DOUBLE,
    weather_condition         STRING,
    has_origin_weather        BOOLEAN,
    CONSTRAINT pk_fact_flights      PRIMARY KEY (flight_id),
    CONSTRAINT fk_fact_date         FOREIGN KEY (date_key)           REFERENCES {G}.dim_date,
    CONSTRAINT fk_fact_airline      FOREIGN KEY (airline_key)        REFERENCES {G}.dim_airline,
    CONSTRAINT fk_fact_origin       FOREIGN KEY (origin_airport_key) REFERENCES {G}.dim_airport,
    CONSTRAINT fk_fact_destination  FOREIGN KEY (dest_airport_key)   REFERENCES {G}.dim_airport
)
CLUSTER BY (date_key, origin_airport_key)
COMMENT 'One row per scheduled flight'
""")
print("Tables ready")

# COMMAND ----------

# dim_date: full calendar years (required for BI time intelligence)
run(f"""
INSERT OVERWRITE {G}.dim_date
SELECT d                                       AS date_key,
       CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_int,
       year(d), quarter(d), month(d),
       date_format(d, 'MMMM'),
       day(d),
       weekday(d) + 1,
       date_format(d, 'EEEE'),
       weekofyear(d),
       weekday(d) >= 5,
       (month(d) = 1 AND day(d) = 1)                                         -- New Year's Day
         OR (month(d) = 1 AND weekday(d) = 0 AND day(d) BETWEEN 15 AND 21)   -- Martin Luther King Jr. Day
FROM (
    SELECT explode(sequence(
             date_trunc('YEAR', MIN(flight_date))::DATE,
             last_day(add_months(date_trunc('YEAR', MAX(flight_date))::DATE, 11)),
             INTERVAL 1 DAY)) AS d
    FROM {S}.flights
)
""")

# dim_airline: carriers present in flights + Unknown member
run(f"""
INSERT OVERWRITE {G}.dim_airline
SELECT -1, 'UNK', 'Unknown', NULL
UNION ALL
SELECT ROW_NUMBER() OVER (ORDER BY f.carrier_code),
       f.carrier_code,
       COALESCE(c.carrier_name, f.carrier_code),
       f.carrier_dot_id
FROM (SELECT carrier_code, MAX(carrier_dot_id) AS carrier_dot_id
      FROM {S}.flights GROUP BY carrier_code) f
LEFT JOIN {S}.carriers c ON f.carrier_code = c.carrier_code
""")

# dim_airport: airports used by flights + Unknown member
run(f"""
INSERT OVERWRITE {G}.dim_airport
SELECT -1, 'UNK', 'Unknown', NULL, NULL, NULL, NULL, NULL, NULL, FALSE, FALSE
UNION ALL
SELECT ROW_NUMBER() OVER (ORDER BY a.iata_code),
       a.iata_code, a.airport_name, a.city_name, a.state_code, a.state_name,
       a.latitude, a.longitude, a.elevation_ft, a.is_in_reference,
       w.iata_code IS NOT NULL
FROM {S}.airports a
LEFT JOIN (SELECT DISTINCT iata_code FROM {S}.weather_hourly) w ON a.iata_code = w.iata_code
""")
print("Dimensions loaded")

# COMMAND ----------

# Fact table
run(f"""
INSERT OVERWRITE {G}.fact_flights
SELECT
    sha2(concat_ws('|', f.flight_date, f.carrier_code, f.flight_number,
                   f.origin_airport, f.dest_airport, f.crs_dep_time), 256),
    f.flight_date,
    COALESCE(al.airline_key, -1),
    COALESCE(o.airport_key, -1),
    COALESCE(d.airport_key, -1),
    f.flight_number, f.tail_number, f.crs_dep_time, f.dep_hour, f.dep_time_block,
    f.dep_delay_min, f.arr_delay_min, f.is_dep_delayed_15, f.is_arr_delayed_15,
    f.is_cancelled, f.is_diverted, f.cancellation_reason,
    f.taxi_out_min, f.taxi_in_min, f.air_time_min, f.distance_miles,
    f.carrier_delay_min, f.weather_delay_min, f.nas_delay_min,
    f.security_delay_min, f.late_aircraft_delay_min,
    f.temperature_c, f.precipitation_mm, f.snowfall_cm, f.wind_speed_kmh,
    f.weather_condition, f.has_origin_weather
FROM {S}.flights f
LEFT JOIN {G}.dim_airline al ON f.carrier_code   = al.carrier_code
LEFT JOIN {G}.dim_airport o  ON f.origin_airport = o.iata_code
LEFT JOIN {G}.dim_airport d  ON f.dest_airport   = d.iata_code
""")
print("Fact loaded")

# COMMAND ----------

# Daily aggregate for dashboards
run(f"""
CREATE OR REPLACE TABLE {G}.agg_daily_performance
COMMENT 'Daily KPIs per origin airport and airline'
AS
SELECT date_key, origin_airport_key, airline_key,
       COUNT(*)                                  AS total_flights,
       SUM(is_cancelled)                         AS cancelled_flights,
       SUM(is_diverted)                          AS diverted_flights,
       SUM(is_arr_delayed_15)                    AS delayed_flights,
       ROUND(AVG(arr_delay_min), 2)              AS avg_arr_delay_min,
       ROUND(1 - SUM(is_arr_delayed_15) / NULLIF(COUNT(*) - SUM(is_cancelled) - SUM(is_diverted), 0), 4)
                                                 AS on_time_rate,
       SUM(weather_delay_min)                    AS total_weather_delay_min,
       ROUND(AVG(temperature_c), 1)              AS avg_temperature_c,
       ROUND(SUM(snowfall_cm), 2)                AS total_snowfall_cm
FROM {G}.fact_flights
GROUP BY date_key, origin_airport_key, airline_key
""")
print("Aggregate built")

# COMMAND ----------

# Optimisation
for t in ["fact_flights", "agg_daily_performance"]:
    run(f"OPTIMIZE {G}.{t}")
for t in ["dim_date", "dim_airline", "dim_airport", "fact_flights", "agg_daily_performance"]:
    run(f"ANALYZE TABLE {G}.{t} COMPUTE STATISTICS FOR ALL COLUMNS")
print("Optimized")

# COMMAND ----------

# Checks
display(spark.sql(f"""
SELECT 'dim_date'              AS table_name, COUNT(*) AS row_count FROM {G}.dim_date
UNION ALL SELECT 'dim_airline',            COUNT(*) FROM {G}.dim_airline
UNION ALL SELECT 'dim_airport',            COUNT(*) FROM {G}.dim_airport
UNION ALL SELECT 'fact_flights',           COUNT(*) FROM {G}.fact_flights
UNION ALL SELECT 'agg_daily_performance',  COUNT(*) FROM {G}.agg_daily_performance
UNION ALL SELECT 'fact rows with Unknown key',
       COUNT(*) FROM {G}.fact_flights
       WHERE airline_key = -1 OR origin_airport_key = -1 OR dest_airport_key = -1
"""))

# Star-schema smoke test: performance by airline
display(spark.sql(f"""
SELECT a.carrier_name,
       COUNT(*)                                   AS flights,
       ROUND(100 * AVG(f.is_cancelled), 2)        AS cancel_pct,
       ROUND(100 * AVG(f.is_arr_delayed_15), 2)   AS delayed_pct
FROM {G}.fact_flights f
JOIN {G}.dim_airline a ON f.airline_key = a.airline_key
GROUP BY a.carrier_name
ORDER BY delayed_pct DESC
"""))
