-- Preserve existing weather fact hashes when rebuilding the same source object.
WITH matches AS (
    SELECT
        s.ctid AS staging_row_id,
        MIN(f.source_record_hash::text)::CHAR(64) AS matched_hash,
        COUNT(DISTINCT f.weather_key) AS match_count
    FROM staging.stg_weather_hourly s
    JOIN warehouse.fact_weather_hourly f
      ON f.source_file = s.source_file
     AND (SELECT full_date FROM warehouse.dim_date WHERE date_key = f.date_key)
         + (f.hour_key * INTERVAL '1 hour') = s.weather_timestamp
     AND f.latitude IS NOT DISTINCT FROM s.latitude
     AND f.longitude IS NOT DISTINCT FROM s.longitude
     AND f.temperature_2m IS NOT DISTINCT FROM s.temperature_2m
     AND f.relative_humidity_2m IS NOT DISTINCT FROM s.relative_humidity_2m
     AND f.precipitation_mm IS NOT DISTINCT FROM s.precipitation_mm
     AND f.rain_mm IS NOT DISTINCT FROM s.rain_mm
     AND f.snowfall_cm IS NOT DISTINCT FROM s.snowfall_cm
     AND f.wind_speed_10m_kmh IS NOT DISTINCT FROM s.wind_speed_10m_kmh
    WHERE s.source_file = :'source_key'
      AND (NULLIF(:'start_date', '') IS NULL OR s.weather_timestamp::date >= NULLIF(:'start_date', '')::date)
      AND (NULLIF(:'end_date', '') IS NULL OR s.weather_timestamp::date <= NULLIF(:'end_date', '')::date)
    GROUP BY s.ctid
)
UPDATE staging.stg_weather_hourly s
SET source_record_hash = m.matched_hash
FROM matches m
WHERE s.ctid = m.staging_row_id
  AND m.match_count = 1
  AND s.source_record_hash IS DISTINCT FROM m.matched_hash;

SELECT 'WEATHER_HASH_RECONCILIATION_COMPLETED' AS status;
