# MetroPulse local runbook

## Prerequisites

- Docker Desktop with Compose v2.
- Python 3.13 and the project virtual environment.
- Eclipse Temurin JDK 17 (the Spark launcher selects it explicitly).
- The repository's Hadoop 3.4.1 Windows utilities under `.tools/`.
- The preserved Silo/MinIO Bronze objects and a configured root `.env` file.

## Start and validate infrastructure

```powershell
docker compose --env-file .env -f infra\docker-compose.yml up -d
docker ps
docker exec metropulse-postgres pg_isready -U metropulse -d metropulse
```

## Optional local-file ingestion

If the source files are available locally at the paths configured in `.env`,
upload them to Bronze:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_ingestion.ps1
```

The current machine already has the required source objects in Bronze, so this
step is not needed for the preserved January 2024 validation run.

## Run the pipeline

```powershell
.\.venv\Scripts\Activate.ps1
python -m pytest -q
powershell -ExecutionPolicy Bypass -File scripts\run_spark.ps1 src.storage.test_spark_s3a
powershell -ExecutionPolicy Bypass -File scripts\run_batch.ps1
```

Set `TLC_REPORTING_PERIOD`, `TLC_SOURCE_KEY`, `TLC_ZONE_KEY`, and
`WEATHER_SOURCE_KEY` in `.env` to the source objects for the batch. The batch
runner generates a unique Silver run prefix automatically. Incremental mode
skips unchanged source object versions; use an explicit backfill for a selected
date range:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_batch.ps1 -Mode backfill -StartDate 2024-01-10 -EndDate 2024-01-20
```

The staging loaders replace only the selected trip/weather date range; they do
not truncate unrelated staging data. See [the reliability runbook](reliability_runbook.md)
for retry, reconciliation, schema drift, and idempotency procedures.

## Start the dashboard

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_dashboard.ps1
```

Open `http://localhost:8501`. The dashboard reads the PostgreSQL Gold views.

## Verify warehouse outputs

```sql
SELECT COUNT(*) FROM warehouse.fact_trips;
SELECT COUNT(*) FROM warehouse.fact_weather_hourly;
SELECT * FROM gold.daily_mobility_summary ORDER BY pickup_date;
SELECT * FROM gold.data_quality_summary ORDER BY reporting_period;
SELECT * FROM control.pipeline_runs ORDER BY started_at DESC LIMIT 10;
```

## Stop services safely

```powershell
docker compose --env-file .env -f infra\docker-compose.yml stop
```

Use `stop` for normal shutdown. Do not run `docker compose down -v` unless you
intentionally want to delete the local database and object-store volumes.
