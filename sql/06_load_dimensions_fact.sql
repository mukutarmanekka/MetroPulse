-- Populate source-backed dimensions without deleting prior members.
INSERT INTO warehouse.dim_taxi_zone
    (location_id, borough, zone, service_zone, member_type)
SELECT location_id, borough, zone, service_zone, 'SOURCE'
FROM (
    SELECT DISTINCT pickup_location_id AS location_id,
           pickup_borough AS borough, pickup_zone AS zone,
           pickup_service_zone AS service_zone
    FROM staging.stg_trips
    WHERE source_file = :'source_key'
      AND reporting_period = :'reporting_period'
      AND (NULLIF(:'start_date', '') IS NULL OR pickup_datetime::date >= NULLIF(:'start_date', '')::date)
      AND (NULLIF(:'end_date', '') IS NULL OR pickup_datetime::date <= NULLIF(:'end_date', '')::date)
    UNION
    SELECT DISTINCT dropoff_location_id,
           dropoff_borough, dropoff_zone, dropoff_service_zone
    FROM staging.stg_trips
    WHERE source_file = :'source_key'
      AND reporting_period = :'reporting_period'
      AND (NULLIF(:'start_date', '') IS NULL OR pickup_datetime::date >= NULLIF(:'start_date', '')::date)
      AND (NULLIF(:'end_date', '') IS NULL OR pickup_datetime::date <= NULLIF(:'end_date', '')::date)
) zones
WHERE location_id IS NOT NULL
ON CONFLICT (location_id) DO UPDATE SET
    borough = EXCLUDED.borough,
    zone = EXCLUDED.zone,
    service_zone = EXCLUDED.service_zone;

INSERT INTO warehouse.dim_vendor (vendor_id, vendor_name, member_type)
SELECT DISTINCT vendor_id, 'Vendor ' || vendor_id::text, 'SOURCE'
FROM staging.stg_trips
WHERE source_file = :'source_key'
  AND reporting_period = :'reporting_period'
  AND (NULLIF(:'start_date', '') IS NULL OR pickup_datetime::date >= NULLIF(:'start_date', '')::date)
  AND (NULLIF(:'end_date', '') IS NULL OR pickup_datetime::date <= NULLIF(:'end_date', '')::date)
  AND vendor_id IS NOT NULL
ON CONFLICT (vendor_id) DO NOTHING;

INSERT INTO warehouse.dim_payment_type (payment_type_id, payment_type_name, member_type)
SELECT DISTINCT payment_type_id,
       CASE payment_type_id
           WHEN 1 THEN 'Credit card'
           WHEN 2 THEN 'Cash'
           WHEN 3 THEN 'No charge'
           WHEN 4 THEN 'Dispute'
           WHEN 5 THEN 'Unknown'
           WHEN 6 THEN 'Voided trip'
           ELSE 'Payment type ' || payment_type_id::text
       END,
       'SOURCE'
FROM staging.stg_trips
WHERE source_file = :'source_key'
  AND reporting_period = :'reporting_period'
  AND (NULLIF(:'start_date', '') IS NULL OR pickup_datetime::date >= NULLIF(:'start_date', '')::date)
  AND (NULLIF(:'end_date', '') IS NULL OR pickup_datetime::date <= NULLIF(:'end_date', '')::date)
  AND payment_type_id IS NOT NULL
ON CONFLICT (payment_type_id) DO UPDATE SET
    payment_type_name = EXCLUDED.payment_type_name;

INSERT INTO warehouse.dim_rate_code (rate_code_id, rate_code_name, member_type)
SELECT DISTINCT rate_code_id,
       CASE rate_code_id
           WHEN 1 THEN 'Standard rate'
           WHEN 2 THEN 'JFK'
           WHEN 3 THEN 'Newark'
           WHEN 4 THEN 'Nassau or Westchester'
           WHEN 5 THEN 'Negotiated fare'
           WHEN 6 THEN 'Group ride'
           WHEN 99 THEN 'Source code 99'
           ELSE 'Rate code ' || rate_code_id::text
       END,
       'SOURCE'
FROM staging.stg_trips
WHERE source_file = :'source_key'
  AND reporting_period = :'reporting_period'
  AND (NULLIF(:'start_date', '') IS NULL OR pickup_datetime::date >= NULLIF(:'start_date', '')::date)
  AND (NULLIF(:'end_date', '') IS NULL OR pickup_datetime::date <= NULLIF(:'end_date', '')::date)
  AND rate_code_id IS NOT NULL
ON CONFLICT (rate_code_id) DO UPDATE SET
    rate_code_name = EXCLUDED.rate_code_name;

INSERT INTO warehouse.fact_trips (
    pickup_date_key, dropoff_date_key, pickup_hour_key, dropoff_hour_key,
    pickup_zone_key, dropoff_zone_key, vendor_key, payment_type_key, rate_code_key,
    source_file, reporting_period, pickup_datetime, dropoff_datetime,
    passenger_count, trip_distance, fare_amount, extra, mta_tax, tip_amount,
    tolls_amount, improvement_surcharge, total_amount, congestion_surcharge,
    airport_fee, trip_duration_minutes, is_distance_anomaly, is_distance_extreme,
    is_fare_anomaly, is_total_amount_anomaly, is_reporting_period_anomaly,
    source_record_hash
)
SELECT
    pd.date_key,
    dd.date_key,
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
    s.is_distance_anomaly, s.is_distance_extreme, s.is_fare_anomaly,
    s.is_total_amount_anomaly,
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
WHERE s.source_file = :'source_key'
  AND s.reporting_period = :'reporting_period'
  AND (NULLIF(:'start_date', '') IS NULL OR s.pickup_datetime::date >= NULLIF(:'start_date', '')::date)
  AND (NULLIF(:'end_date', '') IS NULL OR s.pickup_datetime::date <= NULLIF(:'end_date', '')::date)
  AND s.pickup_datetime IS NOT NULL
  AND s.dropoff_datetime IS NOT NULL
  AND s.dropoff_datetime >= s.pickup_datetime
ON CONFLICT (source_record_hash) DO NOTHING;
