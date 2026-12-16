"""Explicit upstream source schema contracts for TLC and Open-Meteo inputs."""

TLC_REQUIRED_COLUMNS = {
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance",
    "fare_amount",
}

TLC_KNOWN_COLUMNS = TLC_REQUIRED_COLUMNS | {
    "VendorID", "passenger_count", "RatecodeID", "store_and_fwd_flag",
    "payment_type", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge",
    "airport_fee", "cbd_congestion_fee", "ehail_fee", "trip_type",
    "dispatching_base_num", "shared_request_flag", "shared_match_flag",
    "access_a_ride_flag", "request_source",
}

WEATHER_REQUIRED_TOP_LEVEL = {"latitude", "longitude", "hourly"}
WEATHER_REQUIRED_HOURLY = {
    "time", "temperature_2m", "relative_humidity_2m", "precipitation",
    "rain", "snowfall", "wind_speed_10m",
}


def validate_tlc_schema(columns):
    available = set(columns)
    return (
        sorted(TLC_REQUIRED_COLUMNS - available),
        sorted(available - TLC_KNOWN_COLUMNS),
    )


def validate_weather_schema(top_level_columns, hourly_columns):
    top_level = set(top_level_columns)
    hourly = set(hourly_columns)
    return (
        sorted(WEATHER_REQUIRED_TOP_LEVEL - top_level),
        sorted(WEATHER_REQUIRED_HOURLY - hourly),
        sorted(top_level - {
            "latitude", "longitude", "generationtime_ms", "utc_offset_seconds",
            "timezone", "timezone_abbreviation", "elevation", "hourly", "hourly_units",
        }),
    )
