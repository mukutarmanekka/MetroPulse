# MetroPulse reliability and recovery guide

## Operating model

MetroPulse keeps its existing Spark, S3-compatible Bronze/Silver storage, PostgreSQL warehouse, and Streamlit architecture. No Airflow dependency is introduced. scripts/run_batch.ps1 is the supported entry point and delegates orchestration to src.operations.batch.

Every execution creates a row in control.pipeline_runs. Each named stage is recorded in control.pipeline_stages with start/end timestamps, duration, status, row counts, metadata, and failure text. Successful source versions are tracked in control.source_manifest. Schema fingerprints are retained in control.source_schema_history, and row-count comparisons are stored in control.data_reconciliation.

## Normal incremental run

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_ingestion.ps1
powershell -ExecutionPolicy Bypass -File scripts\run_batch.ps1
```

Ingestion computes a SHA-256 checksum for each local source file. If the destination object already carries the same checksum, it is not uploaded again. The batch runner checks the Bronze object's ETag and size against the successful source manifest. Unchanged sources are skipped and still receive an auditable run record. A changed or previously unprocessed source is transformed and loaded.

The first incremental run after installing this reliability layer will process the configured source objects once and seed the manifest. Subsequent unchanged runs should skip the Spark work.

## Idempotency and safe retries

Trip staging is replaced only for the selected source period/date range. Facts are inserted with the existing unique source-record hash contract. Before a changed source is reloaded, stale facts belonging to that exact source object and selected date range are removed; matching hashes remain and are not duplicated. Weather staging and facts follow the same source-key/hash pattern.

The source manifest is committed only after the run stages, reconciliation, and Gold refresh succeed. A failed run therefore remains eligible for retry. If a failure happens after warehouse writes, rerunning is safe: staging is rebuilt for the same scope and the fact hash constraint prevents duplicate rows.

Run the full-month idempotency check twice against the same inclusive date range, then compare warehouse snapshots:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\test_idempotency.ps1 -StartDate 2024-01-01 -EndDate 2024-01-31
```

Run the controlled failure-and-retry recovery check:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\test_recovery.ps1 -StartDate 2024-01-01 -EndDate 2024-01-01
```

Run the end-to-end warehouse assertions after the batch pipeline:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\test_e2e.ps1
```

Inspect the most recent executions:

```sql
SELECT run_id, reporting_period, run_mode, status, started_at, finished_at,
       duration_ms, failure_stage, source_row_count, silver_row_count,
       quarantined_row_count, warehouse_row_count, error_message
FROM control.pipeline_runs ORDER BY run_id DESC LIMIT 20;

SELECT run_id, stage_name, status, duration_ms, input_row_count,
       output_row_count, error_message
FROM control.pipeline_stages ORDER BY stage_id DESC LIMIT 50;
```

## Date-range backfill

The scripts/test_recovery.ps1 check injects a controlled failure immediately
after trip facts are written, confirms that the failed run is recorded, then
reruns the same backfill and compares the warehouse snapshot. The failpoint is
disabled by default and requires both explicit test environment variables.

Backfill is explicit and date-bounded. The range is inclusive. Source files are selected by touched month, while Spark, staging replacement, stale-fact cleanup, weather processing, and reconciliation are constrained to the requested dates.

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_batch.ps1 -Mode backfill -StartDate 2024-01-10 -EndDate 2024-01-20
```

For a multi-month range:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_batch.ps1 -Mode backfill -StartDate 2024-01-15 -EndDate 2024-03-05
```

For months other than the configured TLC_REPORTING_PERIOD, the default Bronze key convention is raw/tlc/yellow/YYYY-MM/yellow_tripdata_YYYY-MM.parquet. Override it with TLC_SOURCE_KEY_TEMPLATE using {period}, for example raw/tlc/yellow/{period}/yellow_tripdata_{period}.parquet. The configured TLC_SOURCE_KEY is used for the configured reporting period.

Backfill intentionally bypasses the source-version skip check. Backfills never advance the whole-object source manifest, because even a full calendar-month backfill intentionally excludes out-of-period source rows outside the requested date range. A backfill changes only the selected pickup dates in trip facts and selected dates in weather facts; unrelated dates remain in the warehouse. The Silver run uses a unique run prefix so previous Silver outputs are retained.

## Failure recovery

1. Find the failed run and its failure_stage in control.pipeline_runs.
2. Inspect that run's stage records and error_message.
3. Correct the underlying issue (missing Bronze key, invalid credentials, unavailable Docker service, schema contract violation, or database failure).
4. Rerun the same command and date range. Do not manually delete warehouse facts or the source manifest to force a retry.
5. Confirm the retry is SUCCEEDED and its reconciliation row is true.

In incremental mode a source is added to the successful manifest only after the whole period run succeeds. Backfills intentionally do not advance the whole-object watermark. Failed or interrupted runs never advance it.

## Reconciliation

For each changed period the pipeline verifies:

- Source rows are greater than or equal to deduplicated rows.
- Deduplicated rows equal Silver-valid rows plus quarantined rows.
- Silver-valid rows equal warehouse fact rows in the selected date range.
- When weather is processed, weather Silver rows equal weather warehouse rows for the same source and selected date range.

```sql
SELECT * FROM control.data_reconciliation ORDER BY reconciliation_id DESC LIMIT 20;
```

A failed reconciliation fails the batch and prevents source-manifest advancement.

## Schema drift

The TLC and weather transforms validate required columns/fields before processing. New, unrecognized fields are reported in the structured logs rather than silently discarded from the schema record. Each source schema fingerprint and JSON schema is retained in control.source_schema_history. Compare recent fingerprints to investigate upstream changes.

## Integration tests

The CI workflow provisions PostgreSQL and the Silo S3-compatible object-store service and runs actual Spark Parquet round-trip against Silo and Spark JDBC round-trip tests. Local unit tests remain independent of Docker:

```powershell
python -m pytest -q tests
```

To run the integration suite locally, start the project services and set METROPULSE_INTEGRATION=1. The integration module loads values from the local .env file when present; variables already set in the process environment take precedence:

```powershell
$env:METROPULSE_INTEGRATION = '1'
python -m pytest -q tests/integration
```

## Spark resource profile

The local Spark launcher defaults to a 4 GB driver heap (`SPARK_DRIVER_MEMORY=4g`) to handle the full January TLC source. The high-volume TLC transform persists intermediate DataFrames to disk rather than retaining two full copies in the JVM heap. Override `SPARK_DRIVER_MEMORY` in the environment when running on a machine with a different memory budget; keep enough physical memory available for the driver, PostgreSQL, and the object store together.

## Performance benchmark

Run the repeatable Spark hash-and-aggregation benchmark:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_benchmark.ps1 -Sizes "10000,100000,500000"
```

It writes artifacts/benchmark.json with input rows, elapsed seconds, output rows, and rows/second. A separately retained verification run is available at artifacts/benchmark-verification-windows.json (Windows 11, Python 3.13.7, Spark 4.3.0, Java 17.0.21.1, 20 logical CPUs). That run processed 500,000 rows at 444,527.7 rows/second with 500,000 unique output records. Benchmark results are environment-specific; retain the machine/runtime context with every result.

## Common failures

| Symptom | Likely cause | Recovery |
|---|---|---|
| Bronze object not found | Wrong period key or ingestion not run | Check TLC_SOURCE_KEY / TLC_SOURCE_KEY_TEMPLATE and upload the source |
| PostgreSQL connection refused | Docker Desktop/service not ready | Start Compose and wait for pg_isready |
| S3A access denied | Endpoint or access key mismatch | Verify .env S3 endpoint and MinIO credentials |
| Required source field missing | Upstream schema changed | Inspect schema drift output and update the validated contract deliberately |
| JDBC timeout | Large write or constrained local resources | Retry after service recovery; inspect stage duration/logs before changing batch size |
| Reconciliation mismatch | Missing, duplicate, or stale rows | Inspect run-scoped stage counts and control.data_reconciliation; retry same scope |

## Safe shutdown

```powershell
docker compose --env-file .env -f infra\docker-compose.yml stop
```

Do not use docker compose down -v for routine shutdown: the object-store and warehouse volumes contain the project's persistent data.