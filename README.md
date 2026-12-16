# MetroPulse

**Urban Mobility Analytics Platform**

MetroPulse is an end-to-end data engineering and analytics project built around
NYC Taxi & Limousine Commission trip records and hourly weather observations.
It ingests source data, stores it in a medallion-style object store, transforms
it with Apache Spark, loads a dimensional PostgreSQL warehouse, and exposes
analytics through a Streamlit dashboard.

## Architecture

1. **Source** — NYC TLC Yellow Taxi Trip Records, Taxi Zone Lookup, and hourly weather.
2. **Bronze** — source-aligned Parquet/CSV/JSON objects in Silo/MinIO.
3. **Silver** — PySpark typing, exact deduplication, zone enrichment, validation,
   anomaly flags, and separate structural/out-of-period outputs.
4. **Warehouse** — PostgreSQL staging, date/hour/zone/vendor/payment/rate
   dimensions, trip fact, and hourly weather fact.
5. **Gold** — daily mobility, hourly demand, zone demand, route performance,
   data quality, and weather-mobility analytics views.
6. **Dashboard** — Streamlit + Plotly.

## Dashboard

![MetroPulse dashboard overview](docs/screenshots/dashboard-overview.webp)

The repository includes [four screenshots from the running dashboard](docs/screenshots/README.md),
covering the mobility overview, pickup-zone/weather analysis, top routes, and
data quality. See [the architecture diagram](docs/architecture.md) for the
end-to-end system flow.

## Technology

Python 3.13 · PySpark 4.3 · Java 17 · Hadoop 3.4.1 Windows utilities ·
PostgreSQL 17 · Silo/MinIO · S3A · Parquet · Streamlit · Plotly · Docker Compose

## Preserved local source data

The existing object-store volume was reused without deleting its buckets.
The preserved Bronze bucket contains:

- raw/tlc/yellow/2024-01/yellow_tripdata_2024-01.parquet
- raw/tlc/yellow/2024-02/yellow_tripdata_2024-02.parquet
- raw/tlc/yellow/2024-03/yellow_tripdata_2024-03.parquet
- raw/zones/taxi_zone_lookup.csv
- raw/weather/open_meteo_nyc_2024-01-01_2024-03-31.json

The current local validation period is January 2024. The previously used
September 2026 TLC Parquet file is not currently present in the new project
folder or the preserved Bronze bucket. Restore it before changing the run
period to September 2026.

## Validated local run (January 2024)

The current workstation run completed against the preserved Bronze source objects:

| Check | Result |
|---|---:|
| Structurally valid Silver trip rows | 2,964,568 |
| Quarantined structural failures | 56 |
| Out-of-period trips retained for audit | 18 |
| PostgreSQL trip fact rows | 2,964,568 |
| Hourly weather observations | 2,184 |
| Gold daily records | 31 |
| In-period trips in Gold | 2,964,550 |

The Gold daily revenue aggregation is $79,454,065.50 for this source period.
The 18 out-of-period records are excluded from in-period Gold metrics but remain
in the warehouse for reconciliation. The validation run also confirmed S3A
write/read access, Python compilation, and the unit test suite.

## Quick start

1. Start infrastructure:
   docker compose --env-file .env -f infra/docker-compose.yml up -d

2. Create/activate the Python environment and install dependencies:
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   Optional local upload: powershell -ExecutionPolicy Bypass -File scripts\run_ingestion.ps1
   (only needed when the source files are present under data/raw/; the current
   Bronze objects are already available in the preserved object store).

3. Run the S3A connectivity test:
   powershell -ExecutionPolicy Bypass -File scripts\run_spark.ps1 src.storage.test_spark_s3a

4. Run the incremental batch workflow (unchanged Bronze objects are skipped):
   powershell -ExecutionPolicy Bypass -File scripts\run_batch.ps1

   Run a date-range backfill without rebuilding unrelated dates:
   powershell -ExecutionPolicy Bypass -File scripts\run_batch.ps1 -Mode backfill -StartDate 2024-01-10 -EndDate 2024-01-20

5. Start the dashboard:
   powershell -ExecutionPolicy Bypass -File scripts\run_dashboard.ps1

## Reproducible validation

Run the fast local checks (Python compilation, config validation, and tests):

    python scripts/validate_config.py
    python -m compileall -q src dashboard tests scripts
    python -m pytest -q tests

The Spark quality tests cover deterministic source-hash deduplication,
missing/reversed timestamps, and pickup dates outside the selected reporting
month. CI also runs Spark-to-S3-compatible-storage Parquet and Spark-to-PostgreSQL JDBC
integration tests against disposable service containers.

Verify that a controlled failure after warehouse writes is audited and
a retry reaches the same warehouse state:

    powershell -ExecutionPolicy Bypass -File scripts\test_recovery.ps1

Verify that running the same backfill twice leaves the warehouse snapshot
unchanged:

    powershell -ExecutionPolicy Bypass -File scripts\test_idempotency.ps1

Run a reproducible Spark processing benchmark at increasing input sizes:

    powershell -ExecutionPolicy Bypass -File scripts\run_benchmark.ps1 -Sizes "10000,100000,500000"

The JSON benchmark report is written to artifacts/benchmark.json. A local
warm-JVM run on Windows 11, Python 3.13.7, Spark 4.3.0, Java 17.0.21, and 20 logical CPUs produced:

| Input rows | Duration | Rows / second |
|---:|---:|---:|
| 10,000 | 1.7856 s | 5,600 |
| 100,000 | 0.7790 s | 128,373 |
| 500,000 | 1.0677 s | 468,282 |

These are workstation measurements for the benchmark's hash-and-aggregate
workload, not a claim about end-to-end TLC pipeline throughput.

For a full local pipeline run followed by warehouse assertions:

    powershell -ExecutionPolicy Bypass -File scripts\test_e2e.ps1

This command expects Docker Desktop, a configured root .env file, and the
Bronze source objects referenced by that configuration. To run only the
warehouse assertions against an already completed run:

    powershell -ExecutionPolicy Bypass -File scripts\test_e2e.ps1 -SkipPipeline

## Local services

- PostgreSQL: localhost:5433
- Silo/MinIO API: http://localhost:9000
- Silo/MinIO console: http://localhost:9001

The existing object-store volume metropulse_object_store_data is mounted as
an external volume and is not deleted or recreated. PostgreSQL uses the
dedicated volume metropulse_postgres_data.

## Object-store layout

The current preserved environment uses separate buckets:

- bronze — raw TLC and weather files.
- silver — validated batch and streaming outputs.
- quarantine — structurally invalid records.
- gold — existing analytics outputs.
- checkpoints — streaming checkpoints.
- metropulse — isolated S3A connectivity-test objects.

Each batch writes to batch/{SILVER_RUN_ID}/ prefixes. The validated local
run uses rebuild-20261215, keeping pre-existing streaming outputs untouched.

## Warehouse model

- Dimensions: dim_date, dim_hour, dim_taxi_zone, dim_vendor,
  dim_payment_type, and dim_rate_code.
- Facts: fact_trips at one row per TLC trip and fact_weather_hourly at
  one row per hourly weather observation.
- Trip surrogate key: fact_trip_key.
- Special dimension members distinguish unknown, not applicable, and unmapped.
- Source rate-code value 99 is retained as a source value.
- Out-of-period records remain in the warehouse with an anomaly flag and are
  excluded from in-period Gold views.

## Gold views

- gold.daily_mobility_summary
- gold.hourly_demand_summary
- gold.zone_demand_summary
- gold.route_performance_summary
- gold.out_of_period_trip_summary
- gold.data_quality_summary
- gold.weather_mobility_daily

## Repository guide

- src/ingestion/ — upload TLC and weather source files to Bronze.
- src/transformations/ and src/transformation/ — trip and weather Silver transforms.
- src/warehouse/ — Spark-to-PostgreSQL staging loaders.
- src/operations/ — incremental batch orchestration, manifests, audit, and reconciliation.
- src/validation/ and tests/ — data-quality rules, source schema contracts, unit tests, and integration tests.
- sql/ — schemas, dimensions, facts, Gold views, hash reconciliation, and reliability metadata.
- dashboard/ — Streamlit analytics application.
- scripts/ — Windows launchers, end-to-end/idempotency checks, and performance benchmarks.

## Data quality and operations

The batch runner is incremental by default, records per-run and per-stage
metadata, reconciles source/Silver/warehouse counts, and supports date-bounded
backfills. Failed runs do not advance the successful-source manifest, so the
same scope can be safely retried. TLC and weather schema fingerprints are
retained for drift investigation.

See [data quality rules](docs/data_quality_rules.md),
[Silver data contract](docs/silver_data_contract.md),
[architecture notes](docs/architecture.md),
[local runbook](docs/runbook.md), and the
[reliability and recovery guide](docs/reliability_runbook.md).
GitHub Actions runs unit, Spark data-quality, and storage/warehouse integration
tests on pull requests and pushes to the default branch.

Raw datasets, local credentials, downloaded Windows utilities, Docker volumes,
and generated Parquet files are excluded from Git. Never commit .env.