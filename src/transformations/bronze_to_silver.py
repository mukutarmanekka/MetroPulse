import os

from dotenv import load_dotenv
from pyspark.sql import functions as F

from src.storage.spark_session import get_spark

load_dotenv()


def main() -> None:
    bucket = os.getenv("MINIO_BUCKET", "metropulse")
    period = os.getenv("TLC_REPORTING_PERIOD", "2026-09")
    spark = get_spark("MetroPulse-Bronze-To-Silver")

    source = f"s3a://{bucket}/bronze/tlc/yellow_taxi/"
    zones_path = f"s3a://{bucket}/bronze/tlc/reference/taxi_zone_lookup.csv"
    silver_path = f"s3a://{bucket}/silver/tlc/silver_trips"
    quarantine_path = f"s3a://{bucket}/silver/tlc/quarantine"

    trips = spark.read.parquet(source)
    zones = spark.read.option("header", True).option("inferSchema", True).csv(zones_path)

    required = [
        "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "PULocationID", "DOLocationID", "trip_distance", "fare_amount",
    ]
    missing = [name for name in required if name not in trips.columns]
    if missing:
        raise ValueError(f"Required TLC columns are missing: {missing}")

    enriched = (
        trips
        .withColumn("tpep_pickup_datetime", F.to_timestamp("tpep_pickup_datetime"))
        .withColumn("tpep_dropoff_datetime", F.to_timestamp("tpep_dropoff_datetime"))
        .withColumn("trip_distance", F.col("trip_distance").cast("double"))
        .withColumn("fare_amount", F.col("fare_amount").cast("double"))
        .withColumn("reporting_period", F.lit(period))
        .withColumn(
            "is_structurally_valid",
            F.col("tpep_pickup_datetime").isNotNull()
            & F.col("tpep_dropoff_datetime").isNotNull()
            & F.col("PULocationID").isNotNull()
            & F.col("DOLocationID").isNotNull(),
        )
        .withColumn(
            "is_distance_anomaly",
            F.col("trip_distance").isNull() | (F.col("trip_distance") < 0)
            | (F.col("trip_distance") > 100),
        )
        .withColumn(
            "is_fare_anomaly",
            F.col("fare_amount").isNull() | (F.col("fare_amount") < 0)
            | (F.col("fare_amount") > 1000),
        )
        .withColumn("processed_at", F.current_timestamp())
    )

    pickup_zones = zones.select(
        F.col("LocationID").alias("PULocationID"),
        F.col("Borough").alias("pickup_borough"),
        F.col("Zone").alias("pickup_zone"),
        F.col("service_zone").alias("pickup_service_zone"),
    )
    dropoff_zones = zones.select(
        F.col("LocationID").alias("DOLocationID"),
        F.col("Borough").alias("dropoff_borough"),
        F.col("Zone").alias("dropoff_zone"),
        F.col("service_zone").alias("dropoff_service_zone"),
    )

    enriched = enriched.join(pickup_zones, "PULocationID", "left")
    enriched = enriched.join(dropoff_zones, "DOLocationID", "left")

    valid = enriched.filter(F.col("is_structurally_valid"))
    invalid = enriched.filter(~F.col("is_structurally_valid"))

    valid.write.mode("overwrite").partitionBy("reporting_period").parquet(silver_path)
    invalid.write.mode("overwrite").partitionBy("reporting_period").parquet(quarantine_path)

    print(f"SILVER_ROWS={valid.count()}")
    print(f"QUARANTINE_ROWS={invalid.count()}")
    spark.stop()


if __name__ == "__main__":
    main()

