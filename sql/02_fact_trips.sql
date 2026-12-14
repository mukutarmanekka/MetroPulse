CREATE TABLE IF NOT EXISTS staging.stg_trips (
    staging_trip_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_file TEXT NOT NULL,
    reporting_period CHAR(7) NOT NULL,
    vendor_id INTEGER,
    pickup_datetime TIMESTAMP,
    dropoff_datetime TIMESTAMP,
    passenger_count NUMERIC(8, 2),
    trip_distance NUMERIC(12, 3),
    rate_code_id INTEGER,
    store_and_fwd_flag VARCHAR(8),
    pickup_location_id INTEGER,
    dropoff_location_id INTEGER,
    payment_type_id INTEGER,
    fare_amount NUMERIC(14, 2),
    extra NUMERIC(14, 2),
    mta_tax NUMERIC(14, 2),
    tip_amount NUMERIC(14, 2),
    tolls_amount NUMERIC(14, 2),
    improvement_surcharge NUMERIC(14, 2),
    total_amount NUMERIC(14, 2),
    congestion_surcharge NUMERIC(14, 2),
    airport_fee NUMERIC(14, 2),
    request_source TEXT,
    is_distance_anomaly BOOLEAN NOT NULL DEFAULT FALSE,
    is_fare_anomaly BOOLEAN NOT NULL DEFAULT FALSE,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS warehouse.fact_trips (
    fact_trip_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pickup_date_key INTEGER NOT NULL REFERENCES warehouse.dim_date(date_key),
    dropoff_date_key INTEGER NOT NULL REFERENCES warehouse.dim_date(date_key),
    pickup_hour_key SMALLINT NOT NULL REFERENCES warehouse.dim_hour(hour_key),
    dropoff_hour_key SMALLINT NOT NULL REFERENCES warehouse.dim_hour(hour_key),
    pickup_zone_key INTEGER NOT NULL REFERENCES warehouse.dim_taxi_zone(zone_key),
    dropoff_zone_key INTEGER NOT NULL REFERENCES warehouse.dim_taxi_zone(zone_key),
    vendor_key INTEGER NOT NULL REFERENCES warehouse.dim_vendor(vendor_key),
    payment_type_key INTEGER NOT NULL REFERENCES warehouse.dim_payment_type(payment_type_key),
    rate_code_key INTEGER NOT NULL REFERENCES warehouse.dim_rate_code(rate_code_key),
    source_file TEXT NOT NULL,
    reporting_period CHAR(7) NOT NULL,
    pickup_datetime TIMESTAMP NOT NULL,
    dropoff_datetime TIMESTAMP NOT NULL,
    passenger_count NUMERIC(8, 2),
    trip_distance NUMERIC(12, 3),
    fare_amount NUMERIC(14, 2),
    extra NUMERIC(14, 2),
    mta_tax NUMERIC(14, 2),
    tip_amount NUMERIC(14, 2),
    tolls_amount NUMERIC(14, 2),
    improvement_surcharge NUMERIC(14, 2),
    total_amount NUMERIC(14, 2),
    congestion_surcharge NUMERIC(14, 2),
    airport_fee NUMERIC(14, 2),
    trip_duration_minutes NUMERIC(12, 2),
    is_distance_anomaly BOOLEAN NOT NULL DEFAULT FALSE,
    is_fare_anomaly BOOLEAN NOT NULL DEFAULT FALSE,
    is_reporting_period_anomaly BOOLEAN NOT NULL DEFAULT FALSE,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ix_fact_trips_reporting_period
    ON warehouse.fact_trips (reporting_period);
CREATE INDEX IF NOT EXISTS ix_fact_trips_pickup_datetime
    ON warehouse.fact_trips (pickup_datetime);
CREATE INDEX IF NOT EXISTS ix_fact_trips_pickup_zone
    ON warehouse.fact_trips (pickup_zone_key);
CREATE INDEX IF NOT EXISTS ix_fact_trips_dropoff_zone
    ON warehouse.fact_trips (dropoff_zone_key);
