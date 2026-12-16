import os

import psycopg
from dotenv import load_dotenv
from pyspark.sql import functions as F

from src.storage.spark_session import get_spark

load_dotenv()


def main() -> None:
    silver_bucket = os.getenv("SILVER_BUCKET", "silver")
    run_id = os.getenv("SILVER_RUN_ID", "local")
    source_path = f"s3a://{silver_bucket}/batch/{run_id}/weather/hourly"

    spark = get_spark("MetroPulse-Weather-To-PostgreSQL")
    weather = spark.read.parquet(source_path)
    start_date = os.getenv("TLC_RANGE_START_DATE") if os.getenv("METROPULSE_MODE") == "backfill" else None
    end_date = os.getenv("TLC_RANGE_END_DATE") if os.getenv("METROPULSE_MODE") == "backfill" else None
    if start_date:
        weather = weather.filter(F.to_date("weather_timestamp") >= F.lit(start_date).cast("date"))
    if end_date:
        weather = weather.filter(F.to_date("weather_timestamp") <= F.lit(end_date).cast("date"))
    fields = [
        "weather_timestamp", "latitude", "longitude", "temperature_2m",
        "relative_humidity_2m", "precipitation_mm", "rain_mm", "snowfall_cm",
        "wind_speed_10m_kmh", "source_file",
    ]
    output = weather.withColumn(
        "source_record_hash",
        F.sha2(F.to_json(F.struct(*[F.col(name) for name in fields])), 256),
    ).select("source_record_hash", *fields)

    db = {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5433")),
        "dbname": os.getenv("POSTGRES_DB", "metropulse"),
        "user": os.getenv("POSTGRES_USER", "metropulse"),
        "password": os.getenv("POSTGRES_PASSWORD", ""),
    }
    with psycopg.connect(**db) as connection:
        with connection.cursor() as cursor:
            source_key = os.getenv("WEATHER_SOURCE_KEY", "raw/weather/open_meteo_nyc_2024-01-01_2024-03-31.json")
            if start_date or end_date:
                cursor.execute(
                    """DELETE FROM staging.stg_weather_hourly
                       WHERE source_file = %s
                         AND (%s::date IS NULL OR weather_timestamp::date >= %s::date)
                         AND (%s::date IS NULL OR weather_timestamp::date <= %s::date)""",
                    (source_key, start_date, start_date, end_date, end_date),
                )
            else:
                cursor.execute("DELETE FROM staging.stg_weather_hourly WHERE source_file = %s", (source_key,))

    properties = {
        "user": db["user"],
        "password": db["password"],
        "driver": "org.postgresql.Driver",
        "batchsize": "2000",
        "reWriteBatchedInserts": "true",
        "options": "-c TimeZone=UTC",
    }
    jdbc_url = f"jdbc:postgresql://{db['host']}:{db['port']}/{db['dbname']}"
    row_count = output.count()
    output.repartition(2).write.mode("append").jdbc(
        jdbc_url, "staging.stg_weather_hourly", properties=properties
    )
    print(f"WEATHER_STAGING_ROWS={row_count}")
    spark.stop()


if __name__ == "__main__":
    main()
