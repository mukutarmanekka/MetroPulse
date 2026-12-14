ALTER TABLE staging.stg_trips ADD COLUMN IF NOT EXISTS is_distance_extreme BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE staging.stg_trips ADD COLUMN IF NOT EXISTS is_total_amount_anomaly BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE warehouse.fact_trips ADD COLUMN IF NOT EXISTS is_distance_extreme BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE warehouse.fact_trips ADD COLUMN IF NOT EXISTS is_total_amount_anomaly BOOLEAN NOT NULL DEFAULT FALSE;

UPDATE staging.stg_trips
SET is_distance_anomaly = (trip_distance IS NULL OR trip_distance <= 0 OR trip_distance > 100),
    is_distance_extreme = (trip_distance > 1000),
    is_fare_anomaly = (fare_amount IS NULL OR fare_amount < 0),
    is_total_amount_anomaly = (total_amount IS NULL OR total_amount < 0)
WHERE is_distance_anomaly IS DISTINCT FROM (trip_distance IS NULL OR trip_distance <= 0 OR trip_distance > 100)
   OR is_distance_extreme IS DISTINCT FROM (trip_distance > 1000)
   OR is_fare_anomaly IS DISTINCT FROM (fare_amount IS NULL OR fare_amount < 0)
   OR is_total_amount_anomaly IS DISTINCT FROM (total_amount IS NULL OR total_amount < 0);

UPDATE warehouse.fact_trips
SET is_distance_anomaly = (trip_distance IS NULL OR trip_distance <= 0 OR trip_distance > 100),
    is_distance_extreme = (trip_distance > 1000),
    is_fare_anomaly = (fare_amount IS NULL OR fare_amount < 0),
    is_total_amount_anomaly = (total_amount IS NULL OR total_amount < 0)
WHERE is_distance_anomaly IS DISTINCT FROM (trip_distance IS NULL OR trip_distance <= 0 OR trip_distance > 100)
   OR is_distance_extreme IS DISTINCT FROM (trip_distance > 1000)
   OR is_fare_anomaly IS DISTINCT FROM (fare_amount IS NULL OR fare_amount < 0)
   OR is_total_amount_anomaly IS DISTINCT FROM (total_amount IS NULL OR total_amount < 0);
