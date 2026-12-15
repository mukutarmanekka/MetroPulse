import os

from dotenv import load_dotenv
from pyspark.sql import functions as F

from src.storage.spark_session import get_spark
from src.validation.spark_rules import (
    deduplicate_source_rows,
    out_of_period_condition,
    valid_timestamp_condition,
)

load_dotenv()


def main() -> None:
    bronze_bucket = os.getenv("BRONZE_BUCKET", "bronze")
    silver_bucket = os.getenv("SILVER_BUCKET", "silver")
    quarantine_bucket = os.getenv("QUARANTINE_BUCKET", "quarantine")
    period = os.getenv("TLC_REPORTING_PERIOD", "2024-01")
    run_id = os.getenv("SILVER_RUN_ID", "local")
    source_key = os.getenv(
        "TLC_SOURCE_KEY",
        f"raw/tlc/yellow/{period}/yellow_tripdata_{period}.parquet",
    )
    zone_key = os.getenv("TLC_ZONE_KEY", "raw/zones/taxi_zone_lookup.csv")

    spark = get_spark("MetroPulse-Bronze-To-Silver")
    source = f"s3a://{bronze_bucket}/{source_key}"
    zones_path = f"s3a://{bronze_bucket}/{zone_key}"
    silver_path = f"s3a://{silver_bucket}/batch/{run_id}/tlc/yellow_trips"
    quarantine_path = f"s3a://{quarantine_bucket}/batch/{run_id}/tlc/yellow_trips"
    out_of_period_path = f"s3a://{silver_bucket}/batch/{run_id}/tlc/out_of_period"

    trips = spark.read.parquet(source)
    zones = spark.read.option("header", True).option("inferSchema", True).csv(zones_path)

    required = [
        "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "PULocationID", "DOLocationID", "trip_distance", "fare_amount",
    ]
    missing = [name for name in required if name not in trips.columns]
    if missing:
        raise ValueError(f"Required TLC columns are missing: {missing}")

    trips = (
        trips
        .withColumn("tpep_pickup_datetime", F.to_timestamp("tpep_pickup_datetime"))
        .withColumn("tpep_dropoff_datetime", F.to_timestamp("tpep_dropoff_datetime"))
        .withColumn("trip_distance", F.col("trip_distance").cast("double"))
        .withColumn("fare_amount", F.col("fare_amount").cast("double"))
        .withColumn(
            "total_amount",
            F.col("total_amount") if "total_amount" in trips.columns
            else F.lit(None).cast("double"),
        )
        .withColumn("reporting_period", F.lit(period))
        .withColumn("source_file", F.lit(source_key))
    )

    # Match the established warehouse hash contract so repeat loads stay idempotent.
    legacy_distance_flag = (
        F.col("trip_distance").isNull()
        | (F.col("trip_distance") < 0)
        | (F.col("trip_distance") > 100)
    )
    legacy_fare_flag = (
        F.col("fare_amount").isNull()
        | (F.col("fare_amount") < 0)
        | (F.col("fare_amount") > 1000)
    )
    trips = (
        trips
        .withColumn("is_distance_anomaly", legacy_distance_flag)
        .withColumn("is_fare_anomaly", legacy_fare_flag)
    )
    excluded_hash_fields = {
        "processed_at", "is_structurally_valid", "quarantine_reason",
        "pickup_borough", "pickup_zone", "pickup_service_zone",
        "dropoff_borough", "dropoff_zone", "dropoff_service_zone",
        "source_record_hash", "is_distance_extreme",
        "is_total_amount_anomaly", "is_reporting_period_anomaly",
    }
    hash_fields = [name for name in trips.columns if name not in excluded_hash_fields]
    trips = (
        trips
        .withColumn(
            "source_record_hash",
            F.sha2(F.to_json(F.struct(*[F.col(name) for name in hash_fields])), 256),
        )
        .transform(lambda dataframe: deduplicate_source_rows(dataframe))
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

    enriched = (
        trips
        .join(pickup_zones, "PULocationID", "left")
        .join(dropoff_zones, "DOLocationID", "left")
        .withColumn(
            "is_reporting_period_anomaly",
            out_of_period_condition("tpep_pickup_datetime", period),
        )
        .withColumn(
            "is_structurally_valid",
            valid_timestamp_condition("tpep_pickup_datetime", "tpep_dropoff_datetime")
            & F.col("PULocationID").isNotNull()
            & F.col("DOLocationID").isNotNull()
            & F.col("pickup_zone").isNotNull()
            & F.col("dropoff_zone").isNotNull(),
        )
        .withColumn(
            "quarantine_reason",
            F.concat_ws(
                ";",
                F.when(F.col("tpep_pickup_datetime").isNull(), F.lit("missing_pickup_timestamp")),
                F.when(F.col("tpep_dropoff_datetime").isNull(), F.lit("missing_dropoff_timestamp")),
                F.when(
                    F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime"),
                    F.lit("invalid_timestamp_chronology"),
                ),
                F.when(F.col("PULocationID").isNull(), F.lit("missing_pickup_location")),
                F.when(F.col("DOLocationID").isNull(), F.lit("missing_dropoff_location")),
                F.when(F.col("pickup_zone").isNull(), F.lit("unmapped_pickup_location")),
                F.when(F.col("dropoff_zone").isNull(), F.lit("unmapped_dropoff_location")),
            ),
        )
        .withColumn(
            "is_distance_anomaly",
            F.col("trip_distance").isNull()
            | (F.col("trip_distance") <= 0)
            | (F.col("trip_distance") > 100),
        )
        .withColumn("is_distance_extreme", F.col("trip_distance") > 1000)
        .withColumn(
            "is_fare_anomaly",
            F.col("fare_amount").isNull() | (F.col("fare_amount") < 0),
        )
        .withColumn(
            "is_total_amount_anomaly",
            F.col("total_amount").cast("double").isNull()
            | (F.col("total_amount").cast("double") < 0),
        )
        .withColumn("processed_at", F.current_timestamp())
    )

    valid = enriched.filter(F.col("is_structurally_valid"))
    invalid = enriched.filter(~F.col("is_structurally_valid"))
    out_of_period = valid.filter(F.col("is_reporting_period_anomaly"))

    valid.write.mode("overwrite").partitionBy("reporting_period").parquet(silver_path)
    invalid.write.mode("overwrite").parquet(quarantine_path)
    out_of_period.write.mode("overwrite").partitionBy("reporting_period").parquet(out_of_period_path)

    print(f"BRONZE_SOURCE={source}")
    print(f"SILVER_PATH={silver_path}")
    print(f"SILVER_ROWS={valid.count()}")
    print(f"QUARANTINE_ROWS={invalid.count()}")
    print(f"OUT_OF_PERIOD_ROWS={out_of_period.count()}")
    spark.stop()


if __name__ == "__main__":
    main()
