INSERT INTO warehouse.fact_weather_hourly (
    date_key, hour_key, latitude, longitude, temperature_2m,
    relative_humidity_2m, precipitation_mm, rain_mm, snowfall_cm,
    wind_speed_10m_kmh, source_file, source_record_hash
)
SELECT
    d.date_key,
    EXTRACT(HOUR FROM s.weather_timestamp)::SMALLINT,
    s.latitude, s.longitude, s.temperature_2m,
    s.relative_humidity_2m, s.precipitation_mm, s.rain_mm,
    s.snowfall_cm, s.wind_speed_10m_kmh,
    s.source_file, s.source_record_hash
FROM staging.stg_weather_hourly s
JOIN warehouse.dim_date d ON d.full_date = s.weather_timestamp::date
WHERE s.source_file = :'source_key'
  AND (NULLIF(:'start_date', '') IS NULL OR s.weather_timestamp::date >= NULLIF(:'start_date', '')::date)
  AND (NULLIF(:'end_date', '') IS NULL OR s.weather_timestamp::date <= NULLIF(:'end_date', '')::date)
  AND s.weather_timestamp IS NOT NULL
ON CONFLICT (source_record_hash) DO NOTHING;

CREATE OR REPLACE VIEW gold.weather_mobility_daily AS
WITH weather_daily AS (
    SELECT
        d.full_date AS weather_date,
        AVG(w.temperature_2m) AS avg_temperature_c,
        AVG(w.relative_humidity_2m) AS avg_relative_humidity_pct,
        SUM(w.precipitation_mm) AS total_precipitation_mm,
        AVG(w.wind_speed_10m_kmh) AS avg_wind_speed_kmh
    FROM warehouse.fact_weather_hourly w
    JOIN warehouse.dim_date d ON d.date_key = w.date_key
    GROUP BY d.full_date
)
SELECT
    m.pickup_date,
    m.trip_count,
    m.total_revenue,
    w.avg_temperature_c,
    w.avg_relative_humidity_pct,
    w.total_precipitation_mm,
    w.avg_wind_speed_kmh
FROM gold.daily_mobility_summary m
LEFT JOIN weather_daily w ON w.weather_date = m.pickup_date;
