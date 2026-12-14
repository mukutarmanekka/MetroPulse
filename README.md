# MetroPulse

**Urban Mobility Analytics Platform**

MetroPulse is an end-to-end data engineering project built around NYC Taxi &
Limousine Commission (TLC) trip data. It ingests raw mobility records, stores
them in a lake-style Bronze layer, transforms and validates them with Apache
Spark, and models trusted data in a PostgreSQL dimensional warehouse.

## Architecture

1. **Source** â€” NYC TLC Yellow Taxi Trip Records and Taxi Zone Lookup.
2. **Bronze** â€” source files stored in MinIO using the S3-compatible API.
3. **Silver** â€” PySpark cleaning, enrichment, quality flags, and quarantine.
4. **Gold** â€” dimensional warehouse and analytics-ready aggregates.
5. **Consumption** â€” SQL analysis and dashboard integration.

## Technology

Python Â· PySpark 4.3 Â· PostgreSQL 17 Â· MinIO Â· S3A Â· Parquet Â· Docker Compose

## Initial dataset

- `yellow_tripdata_2026-09.parquet`
- `taxi_zone_lookup.csv`

Place both files in `data/raw/tlc/`. Download them from the
[official NYC TLC trip record portal](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

## Quick start

1. Copy `.env.example` to `.env` and replace both passwords.
2. Start infrastructure from the repository root:

   `docker compose --env-file .env -f infra/docker-compose.yml up -d`

3. Create a Python environment and install dependencies:

   `python -m venv .venv`

   `.\.venv\Scripts\Activate.ps1`

   `pip install -r requirements.txt`

4. Upload source data to Bronze:

   `python -m src.ingestion.ingest_tlc`

5. Run Bronze-to-Silver processing:

   `python -m src.transformations.bronze_to_silver`

## Storage layout

```text
metropulse/
  bronze/tlc/yellow_taxi/
  bronze/tlc/reference/
  silver/tlc/silver_trips/
  silver/tlc/quarantine/
  gold/tlc/
```

## Warehouse schemas

- `staging` â€” incoming records before dimensional loading.
- `warehouse` â€” fact and dimension tables.
- `control` â€” pipeline batches and operational metadata.

## Development status

Infrastructure and initial pipeline scaffolding are being reconstructed.
The historical design included six dimensions: date, hour, taxi zone, vendor,
payment type, and rate code. Fact loading, Gold aggregates, orchestration,
monitoring, tests, and dashboard integration remain to be rebuilt and verified.

## Data handling

Raw datasets, local credentials, database volumes, and generated Parquet files
are intentionally excluded from Git. Never commit `.env` or access keys.

## License

Add a project license before public distribution.

