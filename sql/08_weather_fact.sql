CREATE TABLE IF NOT EXISTS staging.stg_weather_hourly (
    source_record_hash CHAR(64) NOT NULL,
    weather_timestamp TIMESTAMP NOT NULL,
    latitude NUMERIC(10, 6),
    longitude NUMERIC(10, 6),
    temperature_2m NUMERIC(8, 3),
    relative_humidity_2m NUMERIC(8, 3),
    precipitation_mm NUMERIC(10, 3),
    rain_mm NUMERIC(10, 3),
    snowfall_cm NUMERIC(10, 3),
    wind_speed_10m_kmh NUMERIC(10, 3),
    source_file TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS warehouse.fact_weather_hourly (
    weather_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    date_key INTEGER NOT NULL REFERENCES warehouse.dim_date(date_key),
    hour_key SMALLINT NOT NULL REFERENCES warehouse.dim_hour(hour_key),
    latitude NUMERIC(10, 6),
    longitude NUMERIC(10, 6),
    temperature_2m NUMERIC(8, 3),
    relative_humidity_2m NUMERIC(8, 3),
    precipitation_mm NUMERIC(10, 3),
    rain_mm NUMERIC(10, 3),
    snowfall_cm NUMERIC(10, 3),
    wind_speed_10m_kmh NUMERIC(10, 3),
    source_file TEXT NOT NULL,
    source_record_hash CHAR(64) NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_fact_weather_source_hash
    ON warehouse.fact_weather_hourly(source_record_hash);
CREATE INDEX IF NOT EXISTS ix_fact_weather_date_hour
    ON warehouse.fact_weather_hourly(date_key, hour_key);
