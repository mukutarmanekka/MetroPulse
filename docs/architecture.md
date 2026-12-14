# MetroPulse architecture

## End-to-end data flow

~~~mermaid
flowchart LR
    TLC[NYC TLC Yellow Taxi Parquet]
    ZONES[Taxi Zone Lookup CSV]
    WEATHER[Open-Meteo Hourly JSON]
    INGEST[Python + boto3 ingestion]
    BRONZE[(Silo / MinIO Bronze)]
    SPARK[PySpark transformations]
    SILVER[(Silver Parquet)]
    QUAR[Quarantine Parquet]
    PG[(PostgreSQL)]
    STAGE[Staging tables]
    DIMS[Dimensions]
    FACTS[Fact trips + fact weather]
    GOLD[Gold analytical views]
    DASH[Streamlit + Plotly dashboard]

    TLC --> INGEST
    ZONES --> INGEST
    WEATHER --> INGEST
    INGEST --> BRONZE
    BRONZE --> SPARK
    SPARK --> SILVER
    SPARK --> QUAR
    SILVER --> STAGE
    STAGE --> DIMS
    STAGE --> FACTS
    DIMS --> FACTS
    FACTS --> GOLD
    GOLD --> DASH
~~~

## Layer responsibilities

### Source and Bronze
- NYC TLC Yellow Taxi trip records in Parquet.
- TLC Taxi Zone Lookup in CSV.
- Open-Meteo hourly observations in JSON.
- Source objects are retained in Bronze with their original formats and keys.

### Silver
PySpark reads the Bronze objects through S3A, applies explicit type conversions,
deduplicates exact source rows using SHA-256, enriches pickup/drop-off IDs with
zone attributes, and evaluates structural validity. Structurally invalid rows
are quarantined. Unusual distance and financial values are retained with flags.
Trips whose pickup month differs from the selected reporting period are written
to a separate out-of-period prefix and retained for warehouse audit.

### PostgreSQL warehouse
- staging.stg_trips: typed trip-level staging.
- staging.stg_weather_hourly: typed hourly weather staging.
- warehouse.dim_date, dim_hour, dim_taxi_zone, dim_vendor,
  dim_payment_type, and dim_rate_code.
- warehouse.fact_trips: one row per valid TLC trip record.
- warehouse.fact_weather_hourly: one row per hourly weather observation.
- control.pipeline_runs: batch execution audit trail.

### Gold and dashboard
Gold views expose daily mobility, hourly demand, pickup-zone demand, route
performance, out-of-period reconciliation, data quality, and daily weather /
mobility metrics. The Streamlit dashboard reads these views from PostgreSQL
and presents KPI cards, time-series charts, demand summaries, weather
relationships, and quality tables.

## Warehouse grain and keys

- Trip fact grain: one row per deduplicated, structurally valid source trip.
- Weather fact grain: one row per source weather timestamp and location.
- fact_trip_key and weather_key are warehouse-generated surrogate keys.
- Date and hour are separate dimensions to support independent pickup and
  drop-off role-playing keys.
- Unknown, not-applicable, and unmapped source members use distinct dimension
  members rather than being collapsed into one value.

## Local execution

Docker Compose provides PostgreSQL and Silo/MinIO. Spark runs in local mode
against the S3A-compatible endpoint for development. This keeps the project
reproducible on a single workstation while allowing Spark to be moved to a
distributed cluster later without changing the lake/warehouse contracts.
