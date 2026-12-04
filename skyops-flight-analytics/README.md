# ✈️ SkyOps — Flight Performance Analytics Platform

**An end-to-end data engineering and BI platform on Databricks that turns 544,003 US flights into operational insights on delays, cancellations and weather impact.**

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-1B3139)
![SQL](https://img.shields.io/badge/SQL-4479A1?logo=postgresql&logoColor=white)

![Dashboard overview](docs/images/dashboard_overview.png)

---

## Business context

Airline operations control centres need to answer, every day:

- **How punctual is the network**, and which carriers and airports drag it down?
- **What causes delays**: the airline, the air traffic system, or a late inbound aircraft?
- **How much does weather drive cancellations**, and where does it hit hardest?

SkyOps ingests official flight records, enriches them with hourly weather at the departure airport, models them into a star schema, refreshes daily, and serves an interactive dashboard.

## Key results (January 2026)

| KPI | Value |
|---|---|
| Flights analysed | **544,003** (13 airlines, 342 airports) |
| On-time rate (BTS definition) | **79.22%** |
| Cancellation rate | **4.71%** (25,635 flights) |
| Average arrival delay | **6.4 min** |

**Insights surfaced by the dashboard**

- ❄️ **Snow multiplies the cancellation risk by 7**: 23.5% of flights are cancelled in snow vs 3.3% in clear weather.
- 🌩️ **Weather drives cancellations, not delays**: 88% of cancellations are weather-coded, yet weather explains under 10% of delay minutes.
- 📉 **The 24–26 January winter storm** pushed daily cancellations to ~46% of all flights on 25 January.
- 🔁 **Delays snowball through the day**: delay rate rises from ~10–15% in the morning to ~30–37% in the evening, consistent with *Late Aircraft* being the #2 delay cause.
- 🏆 **Carrier spread of 16 points**: Southwest leads at 84.8% on-time, JetBlue trails at 68.4%.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[BTS On-Time Performance<br/>CSV · 544K flights]
        B[OurAirports<br/>CSV · 86K airports]
        C[BTS Carrier lookup<br/>CSV]
        D[Open-Meteo Historical API<br/>JSON · hourly weather]
    end

    subgraph Databricks["Databricks · Unity Catalog · Delta Lake"]
        V[(Volume<br/>raw_landing)]
        BR[Bronze<br/>raw, append-only<br/>+ technical columns]
        SI[Silver<br/>typed, deduplicated,<br/>enriched with weather]
        GO[Gold<br/>star schema<br/>+ daily aggregate]
        VW[Analytics views]
    end

    A --> V
    B --> V
    C --> V
    V --> BR
    D -- requests --> BR
    BR --> SI --> GO --> VW --> DB[AI/BI Dashboard]

    WF{{Lakeflow Job<br/>daily 00:00 UTC}} -.orchestrates.-> BR
    WF -.-> SI
    WF -.-> GO
```

| Layer | Tables | Responsibility |
|---|---|---|
| **Bronze** | `bts_flights`, `ourairports_airports`, `bts_carriers`, `openmeteo_weather_hourly` | Raw copy of every source, all file columns as STRING, append-only. Every batch carries `_ingestion_date`, `_source_file` / `_source_api`, `_batch_id`. |
| **Silver** | `flights`, `airports`, `carriers`, `weather_hourly` | Typing, normalisation, deduplication on business keys, NULL handling, weather enrichment. Fully rebuilt each run (idempotent). |
| **Gold** | `dim_date`, `dim_airline`, `dim_airport`, `fact_flights`, `agg_daily_performance` | Star schema with surrogate keys, declared PK/FK, Liquid Clustering. |
| **Views** | `vw_flight_analytics`, `vw_delay_causes`, `vw_kpi_summary` | Business-friendly semantic layer for BI. |

## Data sources

| Source | Content | Access |
|---|---|---|
| [BTS — Reporting Carrier On-Time Performance](https://www.transtats.bts.gov/DL_SelectFields.aspx?gnoyr_VQ=FGJ&QO_fu146_anzr=b0-gvzr) | Every US domestic flight: schedule, delays, causes, cancellations | Free CSV download (one month per file) |
| BTS carrier lookup (`L_UNIQUE_CARRIERS`) | Carrier code → airline name | "Get Lookup Table" on the page above |
| [OurAirports](https://ourairports.com/data/) | Airport names and coordinates | Free CSV, updated nightly |
| [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) | Hourly temperature, precipitation, snowfall, wind, WMO weather code | Free, no API key |

> Source data is **not** versioned in this repository (the flights file alone exceeds GitHub's 100 MB limit). Download the files and upload them to the `raw_landing` volume as described in [How to run](#how-to-run).

## Data quality

All issues below are **real** issues found in the sources, handled in Silver and measured by an automated quality report.

| Issue | Volume | Handling |
|---|---|---|
| Date stored as text (`1/1/2026 12:00:00 AM`) | all rows | Parsed to `DATE` |
| Times recorded as `2400` | 249 values | Normalised to `0000` |
| Delay-cause columns empty when a flight is not delayed | 436,528 rows | Replaced by `0.0` |
| Missing aircraft tail numbers | 4,638 flights | Replaced by `UNKNOWN` |
| Airport missing from reference data (PBI) | 1 airport | Kept via left join, flagged `is_in_reference = false` |
| Re-ingestion of the same file (job re-run) | 544,003 duplicates in test | Removed by deduplication on business key, latest batch wins |
| Weather only available for the 20 busiest airports | 52.5% of flights enriched | Flagged with `has_origin_weather` |

**Idempotency proof:** ingesting the same file twice doubles Bronze (1,088,006 rows) while Silver stays at exactly 544,003 rows.

## Star schema

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_FLIGHTS : date_key
    DIM_AIRLINE ||--o{ FACT_FLIGHTS : airline_key
    DIM_AIRPORT ||--o{ FACT_FLIGHTS : "origin_airport_key"
    DIM_AIRPORT ||--o{ FACT_FLIGHTS : "dest_airport_key"

    FACT_FLIGHTS {
        string flight_id PK
        date date_key FK
        int airline_key FK
        int origin_airport_key FK
        int dest_airport_key FK
        double arr_delay_min
        int is_arr_delayed_15
        int is_cancelled
        double weather_delay_min
        string weather_condition
        double snowfall_cm
    }
    DIM_DATE {
        date date_key PK
        int month
        string day_name
        boolean is_weekend
        boolean is_us_holiday
    }
    DIM_AIRLINE {
        int airline_key PK
        string carrier_code
        string carrier_name
    }
    DIM_AIRPORT {
        int airport_key PK
        string iata_code
        string airport_name
        double latitude
        double longitude
        boolean has_weather_coverage
    }
```

**Design decisions**

- **Surrogate keys**: BTS warns that carrier codes can be reassigned over time, so dimensions use integer keys independent of business codes.
- **Unknown member (`-1`)** in every dimension: no fact row can be lost on a missing reference (0 in the current data).
- **Role-playing dimension**: `dim_airport` serves as both origin and destination.
- **Declared PK/FK constraints** in Unity Catalog, picked up by BI tools for automatic relationships.
- **Explicit DDL + `INSERT OVERWRITE`**: schema and constraints are defined once and preserved across runs.
- **Liquid Clustering** on `(date_key, origin_airport_key)`, the most common dashboard filters, followed by `OPTIMIZE` and column statistics.
- **Full calendar year** in `dim_date`, required by BI time-intelligence functions.

## Orchestration

A Lakeflow Job (`orchestration/skyops_daily_etl.yml`) chains the three layers on serverless compute:

```
Ingestion_Bronze  →  Transformation_Silver  →  Aggregation_Gold
```

- Scheduled **daily at 00:00 UTC**
- **Email alert on failure** (tested: a failing task skips downstream tasks and triggers the alert)
- A single job parameter, `catalog`, is pushed down to every notebook, so the same code runs against any catalog (dev, prod…)
- End-to-end run time: **~2 min 50 s**

![Workflow run](docs/images/workflow_run.png)

## Dashboard

Built with Databricks AI/BI Dashboards on the analytics views: 4 KPI counters and 6 charts, with global filters (period, airline, origin airport) and cross-filtering. See [`dashboards/`](dashboards/).

| | |
|---|---|
| ![Causes and weather](docs/images/dashboard_causes_weather.png) | ![Heatmap and map](docs/images/dashboard_heatmap_map.png) |

## Repository structure

```
skyops-flight-analytics/
├── notebooks/
│   ├── 00_setup.py                  # Unity Catalog: catalog, schemas, volume
│   ├── 01_ingestion_bronze.py       # 3 CSV sources + weather API → Bronze
│   ├── 02_transformation_silver.py  # cleaning, dedup, enrichment, quality report
│   ├── 03_aggregation_gold.py       # star schema, constraints, clustering
│   └── 04_analytics_views.py        # semantic views for BI
├── orchestration/
│   └── skyops_daily_etl.yml         # Lakeflow Job definition
├── dashboards/                      # dashboard description and export
└── docs/images/                     # screenshots
```

Notebooks use the Databricks source format and can be imported directly into a workspace or a Git folder.

## How to run

1. **Workspace**: any Databricks workspace with Unity Catalog and serverless compute (Free Edition works).
2. **Setup**: run `notebooks/00_setup.py` (set the `catalog` widget, default `skyops`).
3. **Data**: download the three files listed in [Data sources](#data-sources) and upload them to the volume:
   - `raw_landing/flights/` ← `T_ONTIME_REPORTING.csv`
   - `raw_landing/airports/` ← `airports.csv`
   - `raw_landing/carriers/` ← `L_UNIQUE_CARRIERS.csv`
4. **Pipeline**: run notebooks `01` → `02` → `03`, or create the job from `orchestration/skyops_daily_etl.yml`.
5. **BI layer**: run `04_analytics_views.py`, then build or import the dashboard.

## Limitations and next steps

- **Incremental ingestion**: replace the batch re-read with **Auto Loader** so each run only ingests new files.
- **Weather coverage**: extend from the top-20 airports to the full network.
- **Longer history**: several months of data would separate structural patterns (e.g. weekend effect) from one-off events like the January storm.
- **Data quality framework**: move the checks into Lakeflow Declarative Pipelines expectations.
- **Predictive layer**: train a delay / cancellation risk model on the Gold features (weather, hour, carrier, route).

## Author

**Souleimen Hentati** · Data Engineering & Decision Systems
[GitHub](https://github.com/Souleimen-Hentati)
