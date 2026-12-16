import os

import psycopg
from dotenv import load_dotenv
from pyspark.sql import functions as F

from src.storage.spark_session import get_spark

load_dotenv()


def source_column(frame, name: str, data_type: str = "string"):
    if name in frame.columns:
        return F.col(name)
    return F.lit(None).cast(data_type)


def main() -> None:
    silver_bucket = os.getenv("SILVER_BUCKET", "silver")
    run_id = os.getenv("SILVER_RUN_ID", "local")
    period = os.getenv("TLC_REPORTING_PERIOD", "2024-01")
    silver_path = f"s3a://{silver_bucket}/batch/{run_id}/tlc/yellow_trips"

    spark = get_spark("MetroPulse-Silver-To-PostgreSQL")
    silver = spark.read.parquet(silver_path).filter(F.col("reporting_period") == period)
    start_date = os.getenv("TLC_RANGE_START_DATE")
    end_date = os.getenv("TLC_RANGE_END_DATE")
    if start_date:
        silver = silver.filter(F.to_date("tpep_pickup_datetime") >= F.lit(start_date).cast("date"))
    if end_date:
        silver = silver.filter(F.to_date("tpep_pickup_datetime") <= F.lit(end_date).cast("date"))

    if "source_record_hash" not in silver.columns:
        source_fields = [
            name for name in silver.columns
            if name not in {
                "processed_at", "is_structurally_valid", "quarantine_reason",
                "pickup_borough", "pickup_zone", "pickup_service_zone",
                "dropoff_borough", "dropoff_zone", "dropoff_service_zone",
            }
        ]
        silver = silver.withColumn(
            "source_record_hash",
            F.sha2(F.to_json(F.struct(*[F.col(name) for name in source_fields])), 256),
        )

    output = silver.select(
        source_column(silver, "source_record_hash").alias("source_record_hash"),
        source_column(silver, "source_file").alias("source_file"),
        source_column(silver, "reporting_period").alias("reporting_period"),
        source_column(silver, "VendorID", "int").cast("int").alias("vendor_id"),
        source_column(silver, "tpep_pickup_datetime", "timestamp").cast("timestamp").alias("pickup_datetime"),
        source_column(silver, "tpep_dropoff_datetime", "timestamp").cast("timestamp").alias("dropoff_datetime"),
        source_column(silver, "passenger_count", "double").cast("double").alias("passenger_count"),
        source_column(silver, "trip_distance", "double").cast("double").alias("trip_distance"),
        source_column(silver, "RatecodeID", "int").cast("int").alias("rate_code_id"),
        source_column(silver, "store_and_fwd_flag").alias("store_and_fwd_flag"),
        source_column(silver, "PULocationID", "int").cast("int").alias("pickup_location_id"),
        source_column(silver, "DOLocationID", "int").cast("int").alias("dropoff_location_id"),
        source_column(silver, "payment_type", "int").cast("int").alias("payment_type_id"),
        source_column(silver, "fare_amount", "double").cast("double").alias("fare_amount"),
        source_column(silver, "extra", "double").cast("double").alias("extra"),
        source_column(silver, "mta_tax", "double").cast("double").alias("mta_tax"),
        source_column(silver, "tip_amount", "double").cast("double").alias("tip_amount"),
        source_column(silver, "tolls_amount", "double").cast("double").alias("tolls_amount"),
        source_column(silver, "improvement_surcharge", "double").cast("double").alias("improvement_surcharge"),
        source_column(silver, "total_amount", "double").cast("double").alias("total_amount"),
        source_column(silver, "congestion_surcharge", "double").cast("double").alias("congestion_surcharge"),
        source_column(silver, "airport_fee", "double").cast("double").alias("airport_fee"),
        source_column(silver, "request_source").alias("request_source"),
        source_column(silver, "pickup_borough").alias("pickup_borough"),
        source_column(silver, "pickup_zone").alias("pickup_zone"),
        source_column(silver, "pickup_service_zone").alias("pickup_service_zone"),
        source_column(silver, "dropoff_borough").alias("dropoff_borough"),
        source_column(silver, "dropoff_zone").alias("dropoff_zone"),
        source_column(silver, "dropoff_service_zone").alias("dropoff_service_zone"),
        source_column(silver, "is_distance_anomaly", "boolean").cast("boolean").alias("is_distance_anomaly"),
        source_column(silver, "is_distance_extreme", "boolean").cast("boolean").alias("is_distance_extreme"),
        source_column(silver, "is_fare_anomaly", "boolean").cast("boolean").alias("is_fare_anomaly"),
        source_column(silver, "is_total_amount_anomaly", "boolean").cast("boolean").alias("is_total_amount_anomaly"),
    )

    db = {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5433")),
        "dbname": os.getenv("POSTGRES_DB", "metropulse"),
        "user": os.getenv("POSTGRES_USER", "metropulse"),
        "password": os.getenv("POSTGRES_PASSWORD", ""),
    }
    with psycopg.connect(**db) as connection:
        with connection.cursor() as cursor:
            if start_date or end_date:
                cursor.execute(
                    """DELETE FROM staging.stg_trips
                       WHERE reporting_period = %s
                         AND (%s::date IS NULL OR pickup_datetime::date >= %s::date)
                         AND (%s::date IS NULL OR pickup_datetime::date <= %s::date)""",
                    (period, start_date, start_date, end_date, end_date),
                )
            else:
                cursor.execute("DELETE FROM staging.stg_trips WHERE reporting_period = %s", (period,))

    jdbc_url = (
        f"jdbc:postgresql://{db['host']}:{db['port']}/{db['dbname']}"
        "?sslmode=disable&connectTimeout=30&socketTimeout=600&tcpKeepAlive=true"
    )
    properties = {
        "user": db["user"],
        "password": db["password"],
        "driver": "org.postgresql.Driver",
        "batchsize": "1000",
        "reWriteBatchedInserts": "true",
        "options": "-c TimeZone=UTC",
    }
    row_count = output.count()
    output.coalesce(1).write.mode("append").jdbc(
        jdbc_url, "staging.stg_trips", properties=properties
    )
    print(f"SILVER_SOURCE={silver_path}")
    print(f"STAGING_ROWS={row_count}")
    spark.stop()


if __name__ == "__main__":
    main()
