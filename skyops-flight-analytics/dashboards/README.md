# Dashboard

**SkyOps — Flight Performance (January 2026)**, built with Databricks AI/BI Dashboards on top of the Gold analytics views (`vw_flight_analytics`, `vw_delay_causes`).

## Layout

| Row | Visualizations |
|---|---|
| 1 | KPI counters: Total Flights · On-Time Rate · Cancellation Rate · Avg Arrival Delay |
| 2 | Daily Cancellation & Delay Rate (line) · On-Time Rate by Airline (bar) |
| 3 | Delay Minutes by Cause (bar) · Cancellation Rate by Weather (bar) |
| 4 | Delay Rate by Departure Hour & Day (heatmap) · Airports Network (point map) |

Global filters: **Period** (`flight_date`), **Airline** (`carrier_name`), **Origin airport** (`origin_iata`), bound to both datasets. Charts also support cross-filtering (click a point to filter the whole page).

## Import

Export: dashboard `⋮` → **Export** → save the `.lvdash.json` file in this folder.
Import: **Dashboards** → **Create** → **Import dashboard from file**, then point the datasets to your own catalog.
