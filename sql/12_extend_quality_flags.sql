ALTER TABLE staging.stg_trips
    ADD COLUMN IF NOT EXISTS is_distance_extreme BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE staging.stg_trips
    ADD COLUMN IF NOT EXISTS is_total_amount_anomaly BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE warehouse.fact_trips
    ADD COLUMN IF NOT EXISTS is_distance_extreme BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE warehouse.fact_trips
    ADD COLUMN IF NOT EXISTS is_total_amount_anomaly BOOLEAN NOT NULL DEFAULT FALSE;
