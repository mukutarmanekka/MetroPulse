INSERT INTO warehouse.fact_trips (
    pickup_date_key, dropoff_date_key, pickup_hour_key, dropoff_hour_key,
    pickup_zone_key, dropoff_zone_key, vendor_key, payment_type_key, rate_code_key,
    source_file, reporting_period, pickup_datetime, dropoff_datetime,
    passenger_count, trip_distance, fare_amount, extra, mta_tax, tip_amount,
    tolls_amount, improvement_surcharge, total_amount, congestion_surcharge,
    airport_fee, trip_duration_minutes, is_distance_anomaly, is_fare_anomaly,
    is_reporting_period_anomaly, source_record_hash
)
SELECT
    pd.date_key, dd.date_key,
    EXTRACT(HOUR FROM s.pickup_datetime)::SMALLINT,
    EXTRACT(HOUR FROM s.dropoff_datetime)::SMALLINT,
    CASE WHEN s.pickup_location_id IS NULL THEN -1
         WHEN s.pickup_location_id = 0 THEN -2
         ELSE COALESCE(pz.zone_key, -3) END,
    CASE WHEN s.dropoff_location_id IS NULL THEN -1
         WHEN s.dropoff_location_id = 0 THEN -2
         ELSE COALESCE(dz.zone_key, -3) END,
    CASE WHEN s.vendor_id IS NULL THEN -1
         WHEN s.vendor_id = 0 THEN -2
         ELSE COALESCE(v.vendor_key, -3) END,
    CASE WHEN s.payment_type_id IS NULL THEN -1
         WHEN s.payment_type_id = 0 THEN -2
         ELSE COALESCE(pt.payment_type_key, -3) END,
    CASE WHEN s.rate_code_id IS NULL THEN -1
         WHEN s.rate_code_id = 0 THEN -2
         ELSE COALESCE(rc.rate_code_key, -3) END,
    s.source_file, s.reporting_period, s.pickup_datetime, s.dropoff_datetime,
    s.passenger_count, s.trip_distance, s.fare_amount, s.extra, s.mta_tax,
    s.tip_amount, s.tolls_amount, s.improvement_surcharge, s.total_amount,
    s.congestion_surcharge, s.airport_fee,
    EXTRACT(EPOCH FROM (s.dropoff_datetime - s.pickup_datetime)) / 60.0,
    s.is_distance_anomaly, s.is_fare_anomaly,
    TO_CHAR(s.pickup_datetime, 'YYYY-MM') <> s.reporting_period,
    s.source_record_hash
FROM staging.stg_trips s
JOIN warehouse.dim_date pd ON pd.full_date = s.pickup_datetime::date
JOIN warehouse.dim_date dd ON dd.full_date = s.dropoff_datetime::date
LEFT JOIN warehouse.dim_taxi_zone pz ON pz.location_id = s.pickup_location_id
LEFT JOIN warehouse.dim_taxi_zone dz ON dz.location_id = s.dropoff_location_id
LEFT JOIN warehouse.dim_vendor v ON v.vendor_id = s.vendor_id
LEFT JOIN warehouse.dim_payment_type pt ON pt.payment_type_id = s.payment_type_id
LEFT JOIN warehouse.dim_rate_code rc ON rc.rate_code_id = s.rate_code_id
WHERE s.pickup_datetime IS NOT NULL
  AND s.dropoff_datetime IS NOT NULL
  AND s.dropoff_datetime >= s.pickup_datetime
  AND NOT EXISTS (
      SELECT 1 FROM warehouse.fact_trips existing
      WHERE existing.source_record_hash = s.source_record_hash
  );
