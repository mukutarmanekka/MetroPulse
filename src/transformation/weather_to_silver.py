import os

from dotenv import load_dotenv
from pyspark.sql import functions as F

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

    flattened.write.mode("overwrite").parquet(output_path)
    print(f"WEATHER_SOURCE={source}")
    print(f"WEATHER_SILVER_PATH={output_path}")
    print(f"WEATHER_HOURLY_ROWS={flattened.count()}")
    spark.stop()


if __name__ == "__main__":
    main()
