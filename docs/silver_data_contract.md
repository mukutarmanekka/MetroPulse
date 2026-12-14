# Silver trips data contract

## Dataset

Logical dataset: `silver.tlc.yellow_trips`

Source: NYC TLC Yellow Taxi Trip Records and Taxi Zone Lookup.

Current local validation period: January 2024, read from the preserved Bronze
object store. The previously used September 2026 source is a separate dataset
and must be restored to the Bronze prefix before switching the local run period.

Storage format: Parquet in Silo/MinIO.

## Contract principles

- Preserve source columns, including `request_source` when present.
- Normalize pickup/drop-off timestamps and numeric measures.
- Preserve original financial values.
- Add `reporting_period`, `source_file`, `source_record_hash`, and
  `processed_at`.
- Enrich pickup/drop-off locations with borough, zone, and service-zone labels.
- Quarantine missing timestamps, invalid chronology, missing locations, and
  unmapped taxi-zone identifiers.
- Deduplicate exact source-row duplicates by SHA-256 hash.
- Retain anomalous distance/fare/total values with explicit boolean flags.
- Write out-of-period records to a separate Silver prefix and mark them.

## Anomaly fields

- `is_distance_anomaly`: null, zero/negative, or greater than 100 miles.
- `is_distance_extreme`: greater than 1,000 miles.
- `is_fare_anomaly`: null or negative fare.
- `is_total_amount_anomaly`: null or negative total.
- `is_reporting_period_anomaly`: pickup month differs from requested period.

## Outputs

Valid Silver:
`s3a://silver/batch/{run_id}/tlc/yellow_trips/`

Structural quarantine:
`s3a://quarantine/batch/{run_id}/tlc/yellow_trips/`

Out-of-period records:
`s3a://silver/batch/{run_id}/tlc/out_of_period/`
