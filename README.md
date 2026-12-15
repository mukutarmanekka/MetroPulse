# MetroPulse

**Urban Mobility Analytics Platform**

MetroPulse is an end-to-end data engineering and analytics project built around
NYC Taxi & Limousine Commission trip records and hourly weather observations.
It ingests source data, stores it in a medallion-style object store, transforms
it with Apache Spark, loads a dimensional PostgreSQL warehouse, and exposes
analytics through a Streamlit dashboard.

## Architecture

1. **Source** â€” NYC TLC Yellow Taxi Trip Records, Taxi Zone Lookup, and hourly weather.
2. **Bronze** â€” source-aligned Parquet/CSV/JSON objects in Silo/MinIO.
3. **Silver** â€” PySpark typing, exact deduplication, zone enrichment, validation,
   anomaly flags, and separate structural/out-of-period outputs.
4. **Warehouse** â€” PostgreSQL staging, date/hour/zone/vendor/payment/rate
   dimensions, trip fact, and hourly weather fact.
5. **Gold** â€” daily mobility, hourly demand, zone demand, route performance,
   data quality, and weather-mobility analytics views.
6. **Dashboard** â€” Streamlit + Plotly.


## Dashboard preview

![MetroPulse dashboard overview](docs/screenshots/dashboard-overview.png)

See [the architecture diagram](docs/architecture.md) and [dashboard screenshot gallery](docs/screenshots/README.md) for the full system flow and dashboard views.

## Technology

Python 3.13 Â· PySpark 4.3 Â· Java 17 Â· Hadoop 3.4.1 Windows utilities Â·
PostgreSQL 17 Â· Silo/MinIO Â· S3A Â· Parquet Â· Streamlit Â· Plotly Â· Docker Compose

## Preserved local source data

The existing object-store volume was reused without deleting its buckets.
The preserved Bronze bucket contains:

- `raw/tlc/yellow/2024-01/yellow_tripdata_2024-01.parquet`
- `raw/tlc/yellow/2024-02/yellow_tripdata_2024-02.parquet`
- `raw/tlc/yellow/2024-03/yellow_tripdata_2024-03.parquet`
- `raw/zones/taxi_zone_lookup.csv`
- `raw/weather/open_meteo_nyc_2024-01-01_2024-03-31.json`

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

The Gold daily revenue aggregation is `$79,454,065.50` for this source period.
The 18 out-of-period records are excluded from in-period Gold metrics but remain
in the warehouse for reconciliation. The validation run also confirmed S3A
write/read access, Python compilation, and the unit test suite.

## Quick start

1. Start infrastructure:

   `docker compose --env-file .env -f infra/docker-compose.yml up -d`

2. Create/activate the Python environment and install dependencies:

   `python -m venv .venv`

   `.\.venv\Scripts\Activate.ps1`

   `pip install -r requirements.txt`

   Optional local upload: `powershell -ExecutionPolicy Bypass -File scripts\run_ingestion.ps1`
   (only needed when the source files are present under `data/raw/`; the current
   Bronze objects are already available in the preserved object store).

3. Run the S3A connectivity test:

   `powershell -ExecutionPolicy Bypass -File scripts\run_spark.ps1 src.storage.test_spark_s3a`

4. Run the full batch workflow:

   `powershell -ExecutionPolicy Bypass -File scripts\run_batch.ps1`

5. Start the dashboard:

   `powershell -ExecutionPolicy Bypass -File scripts\run_dashboard.ps1`


## Reproducible validation

Run the fast local checks (Python compilation, config validation, and tests):

    python scripts/validate_config.py
    python -m compileall -q src dashboard tests scripts
    python -m pytest -q tests

The Spark quality tests cover deterministic source-hash deduplication,
missing/reversed timestamps, and pickup dates outside the selected reporting
month. The CI workflow runs these checks on pushes and pull requests and also
validates the Docker Compose configuration.

For a full local pipeline run followed by warehouse assertions:

    powershell -ExecutionPolicy Bypass -File scripts\test_e2e.ps1

This command expects Docker Desktop, a configured root .env file, and the
Bronze source objects referenced by that configuration. To run only the
warehouse assertions against an already completed run:

    powershell -ExecutionPolicy Bypass -File scripts\test_e2e.ps1 -SkipPipeline

## Dashboard preview

![MetroPulse dashboard overview](docs/screenshots/dashboard-overview.png)

See [the dashboard sample gallery](docs/screenshots/README.md) and
[architecture diagram](docs/architecture.md) for more detail.

## Local services

- PostgreSQL: `localhost:5433`
- Silo/MinIO API: `http://localhost:9000`
- Silo/MinIO console: `http://localhost:9001`

The existing object-store volume `metropulse_object_store_data` is mounted as
an external volume and is not deleted or recreated. PostgreSQL uses the
dedicated volume `metropulse_postgres_data`.

## Object-store layout

The current preserved environment uses separate buckets:

- `bronze` â€” raw TLC and weather files.
- `silver` â€” validated batch and streaming outputs.
- `quarantine` â€” structurally invalid records.
- `gold` â€” existing analytics outputs.
- `checkpoints` â€” streaming checkpoints.
- `metropulse` â€” isolated S3A connectivity-test objects.

Each batch writes to `batch/{SILVER_RUN_ID}/` prefixes. The validated local
run uses `rebuild-20261215`, keeping pre-existing streaming outputs untouched.

## Warehouse model

- Dimensions: `dim_date`, `dim_hour`, `dim_taxi_zone`, `dim_vendor`,
  `dim_payment_type`, and `dim_rate_code`.
- Facts: `fact_trips` at one row per TLC trip and `fact_weather_hourly` at
  one row per hourly weather observation.
- Trip surrogate key: `fact_trip_key`.
- Special dimension members distinguish unknown, not applicable, and unmapped.
- Source rate-code value 99 is retained as a source value.
- Out-of-period records remain in the warehouse with an anomaly flag and are
  excluded from in-period Gold views.

## Gold views

- `gold.daily_mobility_summary`
- `gold.hourly_demand_summary`
- `gold.zone_demand_summary`
- `gold.route_performance_summary`
- `gold.out_of_period_trip_summary`
- `gold.data_quality_summary`
- `gold.weather_mobility_daily`

## Repository guide

- `src/ingestion/` — upload TLC and weather source files to Bronze.
- `src/transformations/` and `src/transformation/` — trip and weather Silver transforms.
- `src/warehouse/` — Spark-to-PostgreSQL staging loaders.
- `src/validation/` and `tests/` — reusable quality rules and unit tests.
- `sql/` — schemas, dimensions, facts, Gold views, and hash reconciliation.
- `dashboard/` — Streamlit analytics application.
- `scripts/` — Windows launchers for ingestion, Spark, batch, and dashboard.

## Data quality and operations

See [data quality rules](docs/data_quality_rules.md),
[Silver data contract](docs/silver_data_contract.md),
[architecture notes](docs/architecture.md), and the
[local runbook](docs/runbook.md). GitHub Actions runs the unit tests and
Python compilation checks on pushes and pull requests.

Raw datasets, local credentials, downloaded Windows utilities, Docker volumes,
and generated Parquet files are excluded from Git. Never commit `.env`.

