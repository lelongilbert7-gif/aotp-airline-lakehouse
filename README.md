# Airline On-Time Performance Lakehouse
### An end-to-end medallion analytics platform built on Microsoft Fabric

> **Key finding:** Rainy days increase average departure delays by 63% 
> (13.8 → 22.5 min), quantified by joining three independent data sources 
> through a Bronze → Silver → Gold medallion architecture.

---
## Architecture

**Sources → Ingest → Medallion → Serve**

| Layer | Source | Method | Output |
|-------|--------|--------|--------|
| 🟤 Bronze | BTS Flight CSVs | Pipeline Copy | Raw Delta, append-only |
| 🟤 Bronze | SQL DB in Fabric (airlines/airports) | Mirroring + OneLake Shortcuts | Dimension tables |
| 🟤 Bronze | Open-Meteo Weather API | Spark notebook | Daily weather per airport |
| ⚪ Silver | bronze_flights + bronze_weather | PySpark joins + casts | Cleaned, weather-enriched flights |
| 🟡 Gold | silver_flights | PySpark aggregations | Star schema, V-Order optimized |
| 📊 Serve | gold_agg_carrier_daily | Direct Lake semantic model | 7 DAX measures + Power BI report |

**Orchestration:** Fabric Data Pipeline — scheduled daily 6:00 AM EAT

**Lifecycle:** Git (GitHub) → Deployment pipeline Dev → Test → Prod

## Data Sources

| Source | Type | Volume | Fabric feature |
|--------|------|--------|----------------|
| US DOT BTS On-Time Performance | Files (CSV) | 538,837 flights (Jan 2023) | Pipeline Copy → Lakehouse |
| Airlines + Airports reference | Database | 15 airlines, 15 airports | SQL database in Fabric → Mirroring → OneLake Shortcuts |
| Open-Meteo historical weather | REST API | 465 daily records, 15 airports | Spark notebook (requests) |

---

## Medallion Architecture

**Bronze** — raw append-only Delta with ingestion metadata (`_ingest_ts`, `_source_file`). 
Schema-on-read, all strings, no business logic.

**Silver** — typed, deduplicated, weather-joined. 
Flights enriched with daily weather (precipitation, snowfall, wind speed, temperature) 
by matching Origin airport + flight date to Open-Meteo records. 
535,253 rows after deduplication.

**Gold** — star schema aggregated by carrier/route/date/weather. 
229,870 rows. V-Order optimized for Direct Lake reads. 
Includes BTS delay-cause breakdown (carrier vs weather vs NAS).

---

## DAX Measures & Key Findings

| Measure | Result |
|---------|--------|
| Total Flights | 535,253 |
| Overall On-Time % | 78.09% |
| Avg Departure Delay | 13.83 min |
| Rainy Day Avg Delay | 22.53 min |
| Weather Delay Share % | 15.17% |
| Cancellation Rate % | 1.52% |

**Weather impact:** +8.7 min average delay on days with >5mm precipitation — 
a 63% increase over the baseline. Derived by joining BTS flight records with 
independent Open-Meteo weather data across 15 US airports.

**Carrier performance (Jan 2023):**
| Carrier | On-Time % | Avg Delay | Cancel Rate | Weather Delay Share |
|---------|-----------|-----------|-------------|---------------------|
| YX (Republic) | 85.6% | 4.07 min | 1.32% | 22.21% |
| DL (Delta) | 78.96% | 13.93 min | 0.70% | 14.52% |
| WN (Southwest) | 75.07% | 12.40 min | 2.10% | 6.25% |
| B6 (JetBlue) | 73.14% | 18.21 min | 0.77% | 1.80% |
| NK (Spirit) | 69.32% | 18.22 min | 2.12% | 6.43% |

---

## Fabric Items Built

- `lh_aotp` — Lakehouse (Bronze/Silver/Gold Delta tables + OneLake shortcuts)
- `sqldb_refdata` — SQL database in Fabric (auto-mirrors to OneLake)
- `nb_ingest_bronze` — PySpark notebook (download + Bronze + Silver + Gold)
- `sm_aotp` — Direct Lake semantic model (7 DAX measures)
- `rpt_airline_ontime_performance` — Power BI report (4 visuals)
- `pl_aotp_daily` — Data pipeline (scheduled daily, notebook + model refresh)
- `act_aotp_alerts` — Activator alert (fires when On-Time % drops below threshold)
- `dp_aotp` — Deployment pipeline (Dev → Test → Prod)
- `env_aotp` — Custom Spark environment

---

## Skills Demonstrated

| Certification | Domain | Skills |
|---------------|--------|--------|
| **PL-300** | Data Transformation | Power Query concepts, DAX measures, calculated columns, data modeling relationships |
| **PL-300** | Data Visualization | Power BI report design, bar charts, scatter plots, KPI cards, visual-level filters |
| **PL-300** | Data Analysis | Measure branching, filter context, time intelligence, aggregation patterns |
| **DP-600** | Lakehouse | Delta Lake, Bronze/Silver/Gold medallion, schema design, table management |
| **DP-600** | Data Engineering | Spark notebooks, PySpark transforms, MERGE/SCD Type 2, deduplication |
| **DP-600** | Semantic Models | Direct Lake mode, DAX, XMLA endpoint access, model relationships |
| **DP-600** | Data Integration | Pipeline Copy activity, Dataflow Gen2 concepts, incremental loading |
| **DP-700** | Ingest & Transform | Mirroring, OneLake Shortcuts, REST API ingestion, Delta OPTIMIZE/VACUUM |
| **DP-700** | Implement & Manage | SQL database in Fabric, Git integration, deployment pipelines, deployment rules |
| **DP-700** | Monitor & Optimize | V-Order optimization, Spark monitoring hub, Activator alerts, pipeline scheduling |
## How to Reproduce

1. Download BTS On-Time Performance data from `transtats.bts.gov` 
   or Kaggle ("Airline On-Time Performance")
2. Create a Fabric workspace with trial capacity
3. Create `lh_aotp` lakehouse and `sqldb_refdata` SQL database
4. Run `nb_ingest_bronze` notebook — downloads, extracts, and builds 
   all three medallion layers automatically
5. Create Direct Lake semantic model from Gold tables
6. Add DAX measures from the notebook comments
7. Set up Activator alert from the Power BI report

---

## Engineering Decisions

**Why Direct Lake over Import?** No scheduled refresh needed — 
the model frames to the latest Delta version automatically after each pipeline run.

**Why SQL database in Fabric for dimensions?** Auto-mirrors to OneLake at no 
replication cost, demonstrating both Mirroring and Shortcuts without 
an external Azure subscription.

**Why Open-Meteo for weather?** Free, no API key, keyless — 
makes the project fully reproducible by anyone.

**Why V-Order on Gold only?** V-Order benefits Direct Lake reads but 
adds no value for Spark — so Bronze and Silver skip it.

---

*Built by [Gilbert Kiptoo](https://www.linkedin.com/in/gilbertkiptoo/) 
| [BluePeak Analytics](https://lelongilbert7-gif.github.io) 
| Microsoft Fabric DP-600 Certified*
