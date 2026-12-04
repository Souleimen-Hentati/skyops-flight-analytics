# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Analytics views
# MAGIC SQL views consumed by the AI/BI dashboard. They resolve the star-schema joins once, with
# MAGIC business-friendly column names, so dashboards stay decoupled from the physical model.
# MAGIC Views always read the latest Gold data: run once, no scheduling needed.

# COMMAND ----------

dbutils.widgets.text("catalog", "skyops", "Catalog name")
CATALOG = dbutils.widgets.get("catalog")
G = f"{CATALOG}.gold"
print(f"Views will be created in {G}")

# COMMAND ----------

# Main view: one row per flight with all dimension labels
spark.sql(f"""
CREATE OR REPLACE VIEW {G}.vw_flight_analytics
COMMENT 'One row per flight with all dimension labels, for dashboards'
AS
SELECT
    f.flight_id,
    -- Calendar
    d.date_key AS flight_date, d.year, d.month, d.month_name,
    d.day_of_week, d.day_name, d.is_weekend, d.is_us_holiday,
    -- Airline
    al.carrier_code, al.carrier_name, f.flight_number, f.tail_number,
    -- Origin
    o.iata_code  AS origin_iata,  o.airport_name AS origin_airport,
    o.city_name  AS origin_city,  o.state_code   AS origin_state,
    o.latitude   AS origin_latitude, o.longitude AS origin_longitude,
    -- Destination
    de.iata_code AS dest_iata,    de.airport_name AS dest_airport,
    de.city_name AS dest_city,    de.state_code   AS dest_state,
    concat(o.iata_code, ' → ', de.iata_code) AS route,
    -- Schedule and performance
    f.dep_hour, f.dep_time_block,
    f.dep_delay_min, f.arr_delay_min, f.is_arr_delayed_15,
    f.is_cancelled, f.is_diverted, f.cancellation_reason,
    CASE WHEN f.is_cancelled = 1      THEN 'Cancelled'
         WHEN f.is_diverted = 1       THEN 'Diverted'
         WHEN f.is_arr_delayed_15 = 1 THEN 'Delayed'
         ELSE 'On time' END AS flight_status,
    -- Official BTS on-time definition: arrival < 15 min late, among completed flights
    CASE WHEN f.is_cancelled = 0 AND f.is_diverted = 0
         THEN 1 - f.is_arr_delayed_15 END AS is_on_time,
    f.distance_miles, f.air_time_min, f.taxi_out_min,
    -- Origin weather
    f.has_origin_weather, f.weather_condition,
    f.temperature_c, f.precipitation_mm, f.snowfall_cm, f.wind_speed_kmh
FROM {G}.fact_flights f
JOIN {G}.dim_date    d  ON f.date_key           = d.date_key
JOIN {G}.dim_airline al ON f.airline_key        = al.airline_key
JOIN {G}.dim_airport o  ON f.origin_airport_key = o.airport_key
JOIN {G}.dim_airport de ON f.dest_airport_key   = de.airport_key
""")
print("vw_flight_analytics created")

# COMMAND ----------

# Delay causes in long format
spark.sql(f"""
CREATE OR REPLACE VIEW {G}.vw_delay_causes
COMMENT 'Delay minutes by cause, one row per delayed flight and cause'
AS
WITH delayed AS (
    SELECT f.*, al.carrier_name, o.iata_code AS origin_iata
    FROM {G}.fact_flights f
    JOIN {G}.dim_airline al ON f.airline_key        = al.airline_key
    JOIN {G}.dim_airport o  ON f.origin_airport_key = o.airport_key
    WHERE f.is_arr_delayed_15 = 1
)
SELECT date_key AS flight_date, carrier_name, origin_iata, delay_cause, delay_minutes
FROM delayed
LATERAL VIEW stack(5,
    'Carrier',             carrier_delay_min,
    'Weather',             weather_delay_min,
    'National Air System', nas_delay_min,
    'Security',            security_delay_min,
    'Late Aircraft',       late_aircraft_delay_min
) s AS delay_cause, delay_minutes
WHERE delay_minutes > 0
""")
print("vw_delay_causes created")

# COMMAND ----------

# Network-level KPIs
spark.sql(f"""
CREATE OR REPLACE VIEW {G}.vw_kpi_summary
COMMENT 'Network-level KPIs'
AS
SELECT
    COUNT(*)                                         AS total_flights,
    SUM(is_cancelled)                                AS cancelled_flights,
    ROUND(100 * AVG(is_cancelled), 2)                AS cancel_rate_pct,
    ROUND(100 * (1 - AVG(is_arr_delayed_15)), 2)     AS on_time_rate_pct,
    ROUND(AVG(arr_delay_min), 1)                     AS avg_arr_delay_min,
    SUM(is_diverted)                                 AS diverted_flights,
    COUNT(DISTINCT carrier_code)                     AS airlines,
    COUNT(DISTINCT origin_iata)                      AS airports
FROM {G}.vw_flight_analytics
""")
print("vw_kpi_summary created")

# COMMAND ----------

# Checks
display(spark.sql(f"SELECT * FROM {G}.vw_kpi_summary"))

display(spark.sql(f"""
SELECT flight_status, COUNT(*) AS flights,
       ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct
FROM {G}.vw_flight_analytics
GROUP BY flight_status ORDER BY flights DESC
"""))

display(spark.sql(f"""
SELECT delay_cause, ROUND(SUM(delay_minutes) / 60) AS delay_hours
FROM {G}.vw_delay_causes
GROUP BY delay_cause ORDER BY delay_hours DESC
"""))
