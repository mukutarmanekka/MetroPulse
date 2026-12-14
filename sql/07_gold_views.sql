CREATE SCHEMA IF NOT EXISTS gold;

CREATE OR REPLACE VIEW gold.daily_mobility_summary AS
SELECT
    d.full_date AS pickup_date,
    COUNT(*) AS trip_count,
    SUM(COALESCE(f.passenger_count, 0)) AS passenger_count,
    SUM(COALESCE(f.trip_distance, 0)) AS total_distance,
    SUM(COALESCE(f.fare_amount, 0)) AS total_fare,
    SUM(COALESCE(f.total_amount, 0)) AS total_revenue,
    AVG(f.trip_duration_minutes) AS avg_trip_duration_minutes,
    COUNT(*) FILTER (
        WHERE f.is_distance_anomaly OR f.is_fare_anomaly OR f.is_total_amount_anomaly
    ) AS anomaly_trip_count
FROM warehouse.fact_trips f
JOIN warehouse.dim_date d ON d.date_key = f.pickup_date_key
WHERE NOT f.is_reporting_period_anomaly
GROUP BY d.full_date;

CREATE OR REPLACE VIEW gold.hourly_demand_summary AS
SELECT
    d.full_date AS pickup_date,
    h.hour_24 AS pickup_hour,
    COUNT(*) AS trip_count,
    SUM(COALESCE(f.total_amount, 0)) AS total_revenue,
    AVG(f.trip_duration_minutes) AS avg_trip_duration_minutes
FROM warehouse.fact_trips f
JOIN warehouse.dim_date d ON d.date_key = f.pickup_date_key
JOIN warehouse.dim_hour h ON h.hour_key = f.pickup_hour_key
WHERE NOT f.is_reporting_period_anomaly
GROUP BY d.full_date, h.hour_24;

CREATE OR REPLACE VIEW gold.zone_demand_summary AS
SELECT
    z.location_id,
    z.borough,
    z.zone,
    z.service_zone,
    COUNT(*) AS pickup_trip_count,
    AVG(f.trip_distance) AS avg_trip_distance,
    AVG(f.fare_amount) AS avg_fare_amount,
    SUM(COALESCE(f.total_amount, 0)) AS total_revenue
FROM warehouse.fact_trips f
JOIN warehouse.dim_taxi_zone z ON z.zone_key = f.pickup_zone_key
WHERE NOT f.is_reporting_period_anomaly
GROUP BY z.location_id, z.borough, z.zone, z.service_zone;

CREATE OR REPLACE VIEW gold.route_performance_summary AS
SELECT
    p.location_id AS pickup_location_id,
    p.borough AS pickup_borough,
    p.zone AS pickup_zone,
    d.location_id AS dropoff_location_id,
    d.borough AS dropoff_borough,
    d.zone AS dropoff_zone,
    COUNT(*) AS trip_count,
    AVG(f.trip_distance) AS avg_trip_distance,
    AVG(f.trip_duration_minutes) AS avg_trip_duration_minutes,
    AVG(f.fare_amount) AS avg_fare_amount
FROM warehouse.fact_trips f
JOIN warehouse.dim_taxi_zone p ON p.zone_key = f.pickup_zone_key
JOIN warehouse.dim_taxi_zone d ON d.zone_key = f.dropoff_zone_key
WHERE NOT f.is_reporting_period_anomaly
GROUP BY p.location_id, p.borough, p.zone,
         d.location_id, d.borough, d.zone;

CREATE OR REPLACE VIEW gold.out_of_period_trip_summary AS
SELECT
    f.reporting_period,
    d.full_date AS actual_pickup_date,
    COUNT(*) AS trip_count,
    SUM(COALESCE(f.total_amount, 0)) AS total_revenue
FROM warehouse.fact_trips f
JOIN warehouse.dim_date d ON d.date_key = f.pickup_date_key
WHERE f.is_reporting_period_anomaly
GROUP BY f.reporting_period, d.full_date;

CREATE OR REPLACE VIEW gold.data_quality_summary AS
SELECT
    reporting_period,
    COUNT(*) AS total_trip_rows,
    COUNT(*) FILTER (WHERE NOT is_reporting_period_anomaly) AS in_period_rows,
    COUNT(*) FILTER (WHERE is_reporting_period_anomaly) AS out_of_period_rows,
    COUNT(*) FILTER (WHERE is_distance_anomaly) AS distance_anomaly_rows,
    COUNT(*) FILTER (WHERE is_distance_extreme) AS extreme_distance_rows,
    COUNT(*) FILTER (WHERE is_fare_anomaly) AS negative_or_missing_fare_rows,
    COUNT(*) FILTER (WHERE is_total_amount_anomaly) AS negative_or_missing_total_rows
FROM warehouse.fact_trips
GROUP BY reporting_period;
