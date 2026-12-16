import hashlib
import json
import os

from dotenv import load_dotenv
from pyspark.sql import functions as F

from src.validation.schema_contracts import validate_weather_schema

from src.storage.spark_session import get_spark

load_dotenv()


def main() -> None:
    bronze_bucket = os.getenv("BRONZE_BUCKET", "bronze")
    silver_bucket = os.getenv("SILVER_BUCKET", "silver")
    run_id = os.getenv("SILVER_RUN_ID", "local")
    source_key = os.getenv(
        "WEATHER_SOURCE_KEY",
        "raw/weather/open_meteo_nyc_2024-01-01_2024-03-31.json",
    )
    source = f"s3a://{bronze_bucket}/{source_key}"
    output_path = f"s3a://{silver_bucket}/batch/{run_id}/weather/hourly"

    spark = get_spark("MetroPulse-Weather-To-Silver")
    payload = spark.read.option("multiLine", True).json(source)
    top_level_missing, _, unexpected_top_level = validate_weather_schema(payload.columns, [])
    if top_level_missing:
        raise ValueError(f"Weather source schema is missing required top-level fields: {top_level_missing}")
    _, hourly_missing, _ = validate_weather_schema(
        payload.columns, payload.schema["hourly"].dataType.fieldNames()
    )
    if hourly_missing:
        raise ValueError(f"Weather source schema is missing hourly fields: {hourly_missing}")
    schema_json = payload.schema.json()
    schema_hash = hashlib.sha256(schema_json.encode("utf-8")).hexdigest()
    if unexpected_top_level:
        print(f"WEATHER_SCHEMA_DRIFT_COLUMNS={json.dumps(unexpected_top_level)}")
    hourly = payload.select(
        F.col("latitude"),
        F.col("longitude"),
        F.col("hourly.time").alias("time"),
        F.col("hourly.temperature_2m").alias("temperature_2m"),
        F.col("hourly.relative_humidity_2m").alias("relative_humidity_2m"),
        F.col("hourly.precipitation").alias("precipitation_mm"),
        F.col("hourly.rain").alias("rain_mm"),
        F.col("hourly.snowfall").alias("snowfall_cm"),
        F.col("hourly.wind_speed_10m").alias("wind_speed_10m_kmh"),
    )
    zipped = F.arrays_zip(
        "time", "temperature_2m", "relative_humidity_2m",
        "precipitation_mm", "rain_mm", "snowfall_cm", "wind_speed_10m_kmh",
    )
    flattened = hourly.select(
        "latitude", "longitude", F.explode(zipped).alias("weather")
    ).select(
        "latitude", "longitude",
        F.to_timestamp(F.col("weather.time")).alias("weather_timestamp"),
        F.col("weather.temperature_2m").cast("double").alias("temperature_2m"),
        F.col("weather.relative_humidity_2m").cast("double").alias("relative_humidity_2m"),
        F.col("weather.precipitation_mm").cast("double").alias("precipitation_mm"),
        F.col("weather.rain_mm").cast("double").alias("rain_mm"),
        F.col("weather.snowfall_cm").cast("double").alias("snowfall_cm"),
        F.col("weather.wind_speed_10m_kmh").cast("double").alias("wind_speed_10m_kmh"),
    ).withColumn("source_file", F.lit(source_key))
    if os.getenv("METROPULSE_MODE") == "backfill":
        start_date = os.getenv("TLC_RANGE_START_DATE")
        end_date = os.getenv("TLC_RANGE_END_DATE")
        if start_date:
            flattened = flattened.filter(F.to_date("weather_timestamp") >= F.lit(start_date).cast("date"))
        if end_date:
            flattened = flattened.filter(F.to_date("weather_timestamp") <= F.lit(end_date).cast("date"))

    weather_rows = flattened.count()
    flattened.write.mode("overwrite").parquet(output_path)
    print(f"WEATHER_SOURCE={source}")
    print(f"WEATHER_SCHEMA_HASH={schema_hash}")
    print(f"WEATHER_SCHEMA_JSON={schema_json}")
    print(f"WEATHER_SILVER_PATH={output_path}")
    print(f"WEATHER_HOURLY_ROWS={weather_rows}")
    spark.stop()


if __name__ == "__main__":
    main()
