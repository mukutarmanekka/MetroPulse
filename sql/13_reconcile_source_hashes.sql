-- Reuse established warehouse hashes for source rows already loaded.
-- This keeps a rebuilt Silver batch idempotent even if the historical hash
-- serialization contract differs from the current Spark implementation.
WITH matches AS (
    SELECT
        s.staging_trip_id,
        MIN(f.source_record_hash::text)::CHAR(64) AS matched_hash,
        COUNT(DISTINCT f.fact_trip_key) AS match_count
    FROM staging.stg_trips s
    JOIN warehouse.fact_trips f
      ON f.source_file = s.source_file
     AND f.reporting_period = s.reporting_period
     AND f.pickup_datetime = s.pickup_datetime
     AND f.dropoff_datetime = s.dropoff_datetime
     AND f.passenger_count IS NOT DISTINCT FROM s.passenger_count
     AND f.trip_distance IS NOT DISTINCT FROM s.trip_distance
     AND f.fare_amount IS NOT DISTINCT FROM s.fare_amount
     AND f.extra IS NOT DISTINCT FROM s.extra
     AND f.mta_tax IS NOT DISTINCT FROM s.mta_tax
     AND f.tip_amount IS NOT DISTINCT FROM s.tip_amount
     AND f.tolls_amount IS NOT DISTINCT FROM s.tolls_amount
     AND f.improvement_surcharge IS NOT DISTINCT FROM s.improvement_surcharge
     AND f.total_amount IS NOT DISTINCT FROM s.total_amount
     AND f.congestion_surcharge IS NOT DISTINCT FROM s.congestion_surcharge
     AND f.airport_fee IS NOT DISTINCT FROM s.airport_fee
     AND f.is_distance_anomaly IS NOT DISTINCT FROM s.is_distance_anomaly
     AND f.is_distance_extreme IS NOT DISTINCT FROM s.is_distance_extreme
     AND f.is_fare_anomaly IS NOT DISTINCT FROM s.is_fare_anomaly
     AND f.is_total_amount_anomaly IS NOT DISTINCT FROM s.is_total_amount_anomaly
     AND f.is_reporting_period_anomaly =
         (TO_CHAR(s.pickup_datetime, 'YYYY-MM') <> s.reporting_period)
    LEFT JOIN warehouse.dim_taxi_zone pz
      ON pz.location_id = s.pickup_location_id
    LEFT JOIN warehouse.dim_taxi_zone dz
      ON dz.location_id = s.dropoff_location_id
    WHERE s.source_file = :'source_key'
      AND s.reporting_period = :'reporting_period'
      AND (NULLIF(:'start_date', '') IS NULL OR s.pickup_datetime::date >= NULLIF(:'start_date', '')::date)
      AND (NULLIF(:'end_date', '') IS NULL OR s.pickup_datetime::date <= NULLIF(:'end_date', '')::date)
      AND f.pickup_zone_key = CASE
              WHEN s.pickup_location_id IS NULL THEN -1
              WHEN s.pickup_location_id = 0 THEN -2
              ELSE COALESCE(pz.zone_key, -3)
          END
      AND f.dropoff_zone_key = CASE
              WHEN s.dropoff_location_id IS NULL THEN -1
              WHEN s.dropoff_location_id = 0 THEN -2
              ELSE COALESCE(dz.zone_key, -3)
          END
      AND f.vendor_key = CASE
              WHEN s.vendor_id IS NULL THEN -1
              WHEN s.vendor_id = 0 THEN -2
              ELSE COALESCE((SELECT vendor_key FROM warehouse.dim_vendor WHERE vendor_id = s.vendor_id), -3)
          END
      AND f.payment_type_key = CASE
              WHEN s.payment_type_id IS NULL THEN -1
              WHEN s.payment_type_id = 0 THEN -2
              ELSE COALESCE((SELECT payment_type_key FROM warehouse.dim_payment_type WHERE payment_type_id = s.payment_type_id), -3)
          END
      AND f.rate_code_key = CASE
              WHEN s.rate_code_id IS NULL THEN -1
              WHEN s.rate_code_id = 0 THEN -2
              ELSE COALESCE((SELECT rate_code_key FROM warehouse.dim_rate_code WHERE rate_code_id = s.rate_code_id), -3)
          END
    GROUP BY s.staging_trip_id
)
UPDATE staging.stg_trips s
SET source_record_hash = m.matched_hash
FROM matches m
WHERE s.staging_trip_id = m.staging_trip_id
  AND m.match_count = 1
  AND s.source_record_hash IS DISTINCT FROM m.matched_hash;

SELECT 'SOURCE_HASH_RECONCILIATION_COMPLETED' AS status;
