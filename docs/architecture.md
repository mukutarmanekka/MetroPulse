# MetroPulse architecture

MetroPulse is a batch-oriented urban mobility analytics platform. It preserves
raw source objects, transforms them with PySpark, loads a dimensional
PostgreSQL warehouse, and serves analytical views through Streamlit.

## End-to-end architecture

~~~mermaid
flowchart TB
    subgraph SOURCES["1. Source systems"]
        TLC["NYC TLC Yellow Taxi<br/>monthly Parquet"]
        ZONES["TLC Taxi Zone Lookup<br/>CSV"]
        WEATHER["Open-Meteo<br/>hourly JSON"]
    end

    INGEST["Python ingestion<br/>boto3 / S3 API"]
    subgraph LAKE["2. S3-compatible data lake — Silo / MinIO"]
        BRONZE[("BRONZE<br/>immutable source objects")]
        SILVER[("SILVER<br/>typed, deduplicated Parquet")]
        QUAR[("QUARANTINE<br/>structural failures")]
        OOP[("OUT-OF-PERIOD<br/>valid trips outside run month")]
    end

    subgraph COMPUTE["3. Processing and quality"]
        SPARK["Apache Spark / PySpark<br/>S3A connector"]
        VALIDATE["Validation & enrichment<br/>SHA-256 deduplication<br/>timestamp / zone checks<br/>distance and fare flags"]
    end

    subgraph WAREHOUSE["4. PostgreSQL warehouse"]
        STAGING[("staging<br/>stg_trips<br/>stg_weather_hourly")]
        DIMS[("warehouse dimensions<br/>date · hour · zone<br/>vendor · payment · rate")]
        FACTS[("warehouse facts<br/>fact_trips<br/>fact_weather_hourly")]
        AUDIT[("control.pipeline_runs<br/>execution audit")]
        STAGES[("control.pipeline_stages<br/>stage timings / outcomes")]
        MANIFEST[("control.source_manifest<br/>ETag / checksum watermark")]
        SCHEMA[("control.source_schema_history<br/>schema fingerprints")]
        RECON[("control.data_reconciliation<br/>source / Silver / fact counts")]
    end

    GOLD[("5. Gold analytical views<br/>daily · hourly · zone · route<br/>quality · out-of-period · weather")]
    DASH["6. Streamlit + Plotly<br/>interactive analytics dashboard"]

    TLC --> INGEST
    ZONES --> INGEST
    WEATHER --> INGEST
    INGEST --> BRONZE
    BRONZE --> SPARK
    SPARK --> VALIDATE
    VALIDATE --> SILVER
    VALIDATE --> QUAR
    VALIDATE --> OOP
    SILVER --> STAGING
    STAGING --> DIMS
    STAGING --> FACTS
    DIMS --> FACTS
    FACTS --> GOLD
    GOLD --> DASH
    SPARK -. run metrics .-> AUDIT
    STAGING -. reconciliation .-> AUDIT
    FACTS -. row counts .-> AUDIT
    INGEST -. SHA-256 / unchanged upload check .-> MANIFEST
    SPARK -. source schema fingerprint .-> SCHEMA
    AUDIT --> STAGES
    STAGING -. source-to-Silver-to-fact counts .-> RECON
    FACTS -. reconciliation .-> RECON
    MANIFEST -. incremental watermark .-> INGEST
~~~

## Layer responsibilities

### Source and Bronze
- NYC TLC Yellow Taxi trip records in Parquet.
- TLC Taxi Zone Lookup in CSV.
- Open-Meteo hourly observations in JSON.
- Python ingestion hashes local files and skips uploads when the Bronze
  object's stored SHA-256 metadata matches. Bronze keys preserve source lineage.
- The batch runner compares object ETag/size with the successful source manifest;
  unchanged source versions do not trigger a Spark rebuild.

### Silver
PySpark reads Bronze through S3A, applies explicit type conversions, computes
a deterministic SHA-256 source hash, removes exact duplicates, enriches pickup
and drop-off IDs with zone attributes, and evaluates structural validity.
Structurally invalid rows are written to Quarantine. Valid rows outside the
selected pickup month are written to a separate out-of-period prefix and
retained for warehouse audit. Distance and financial anomalies are flagged,
not silently rewritten.

### PostgreSQL warehouse
- staging.stg_trips: typed trip-level staging.
- staging.stg_weather_hourly: typed hourly weather staging.
- warehouse.dim_date, dim_hour, dim_taxi_zone, dim_vendor,
  dim_payment_type, and dim_rate_code.
- warehouse.fact_trips: one row per valid, deduplicated TLC trip.
- warehouse.fact_weather_hourly: one row per hourly weather observation.
- control.pipeline_runs: run mode, requested date range, start/end times,
  duration, status, row counts, failure stage, and error metadata.
- control.pipeline_stages: per-stage start/end times, duration, status,
  input/output counts, and error details.
- control.source_manifest: successful source-object versions and processing
  watermark; updated only after the run succeeds.
- control.source_schema_history: schema JSON and SHA-256 fingerprints.
- control.data_reconciliation: source, deduplicated, Silver, quarantine,
  weather, and warehouse count comparisons.

### Gold and dashboard
Gold views expose daily mobility, hourly demand, pickup-zone demand, route
performance, out-of-period reconciliation, data quality, and daily weather /
mobility metrics. Streamlit reads these views from PostgreSQL and presents KPI
cards, time-series charts, demand summaries, weather relationships, and
quality tables.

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
distributed cluster later without changing lake and warehouse contracts.

## Dashboard screenshots

See the dashboard gallery in docs/screenshots/README.md for captured
application screenshots and the views represented by each image.
