# Silver trips data contract

## Dataset

Logical dataset: `silver.tlc.silver_trips`

Source: NYC TLC Yellow Taxi Trip Records and Taxi Zone Lookup.

Initial reporting period: September 2026.

Storage format: Parquet in MinIO.

## Contract principles

- Preserve all source columns unless a documented transformation is required.
- Normalize pickup/drop-off timestamps to Spark timestamps.
- Cast trip_distance and fare_amount to numeric types without overwriting source
  lineage fields.
- Add reporting_period and processed_at metadata.
- Add is_structurally_valid, is_distance_anomaly, and is_fare_anomaly flags.
- Enrich pickup and drop-off locations with TLC zone attributes.
- Quarantine structurally invalid records.
- Retain structurally valid anomalous records with flags.

## Expected location enrichment

Pickup: pickup_borough, pickup_zone, pickup_service_zone.

Drop-off: dropoff_borough, dropoff_zone, dropoff_service_zone.

## Output locations

Valid Silver records:
`s3a://metropulse/silver/tlc/silver_trips/`

Quarantined records:
`s3a://metropulse/silver/tlc/quarantine/`

## Compatibility note

The TLC source schema can evolve. Validate the input schema and the current
TLC data dictionary before promoting this contract to a production release.
