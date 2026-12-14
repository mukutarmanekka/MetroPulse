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
            cursor.execute("DELETE FROM staging.stg_weather_hourly WHERE source_file = %s", (os.getenv("WEATHER_SOURCE_KEY", "raw/weather/open_meteo_nyc_2024-01-01_2024-03-31.json"),))

    properties = {
        "user": db["user"],
        "password": db["password"],
        "driver": "org.postgresql.Driver",
        "batchsize": "2000",
        "reWriteBatchedInserts": "true",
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
