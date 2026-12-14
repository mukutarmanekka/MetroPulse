ALTER TABLE staging.stg_trips ADD COLUMN IF NOT EXISTS source_record_hash CHAR(64);
ALTER TABLE staging.stg_trips ADD COLUMN IF NOT EXISTS pickup_borough VARCHAR(64);
ALTER TABLE staging.stg_trips ADD COLUMN IF NOT EXISTS pickup_zone VARCHAR(128);
ALTER TABLE staging.stg_trips ADD COLUMN IF NOT EXISTS pickup_service_zone VARCHAR(64);
ALTER TABLE staging.stg_trips ADD COLUMN IF NOT EXISTS dropoff_borough VARCHAR(64);
ALTER TABLE staging.stg_trips ADD COLUMN IF NOT EXISTS dropoff_zone VARCHAR(128);
ALTER TABLE staging.stg_trips ADD COLUMN IF NOT EXISTS dropoff_service_zone VARCHAR(64);

ALTER TABLE warehouse.fact_trips ADD COLUMN IF NOT EXISTS source_record_hash CHAR(64);
CREATE UNIQUE INDEX IF NOT EXISTS ux_fact_trips_source_record_hash
    ON warehouse.fact_trips(source_record_hash);

INSERT INTO warehouse.dim_vendor (vendor_key, vendor_id, vendor_name, member_type)
VALUES (-3, NULL, 'Unmapped', 'UNMAPPED')
ON CONFLICT (vendor_key) DO NOTHING;

INSERT INTO warehouse.dim_payment_type
    (payment_type_key, payment_type_id, payment_type_name, member_type)
VALUES (-3, NULL, 'Unmapped', 'UNMAPPED')
ON CONFLICT (payment_type_key) DO NOTHING;

INSERT INTO warehouse.dim_rate_code
    (rate_code_key, rate_code_id, rate_code_name, member_type)
VALUES (-3, NULL, 'Unmapped', 'UNMAPPED')
ON CONFLICT (rate_code_key) DO NOTHING;
