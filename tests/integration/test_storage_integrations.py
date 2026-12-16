import os
import uuid

import boto3
import psycopg
import pytest
from dotenv import load_dotenv

from src.storage.spark_session import get_spark, stop_spark


load_dotenv()


pytestmark = pytest.mark.skipif(
    os.getenv("METROPULSE_INTEGRATION") != "1",
    reason="Set METROPULSE_INTEGRATION=1 with PostgreSQL and an S3-compatible object store available",
)


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "metropulse"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", "metropulse-secret"),
        region_name=os.getenv("S3_REGION", "us-east-1"),
    )


def _db_config():
    return {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "metropulse"),
        "user": os.getenv("POSTGRES_USER", "metropulse"),
        "password": os.getenv("POSTGRES_PASSWORD", "metropulse-password"),
    }


def test_spark_round_trip_to_s3_compatible_object_store():
    bucket = os.getenv("SILVER_BUCKET", "metropulse-it")
    key = f"integration-tests/{uuid.uuid4().hex}/roundtrip"
    client = _s3_client()
    try:
        client.head_bucket(Bucket=bucket)
    except Exception:
        client.create_bucket(Bucket=bucket)

    spark = get_spark("MetroPulse-Integration-S3")
    try:
        source = spark.createDataFrame([(1, "bronze"), (2, "silver")], ["id", "layer"])
        path = f"s3a://{bucket}/{key}"
        source.write.mode("overwrite").parquet(path)
        actual = spark.read.parquet(path).orderBy("id").collect()
        assert [(row.id, row.layer) for row in actual] == [(1, "bronze"), (2, "silver")]
    finally:
        stop_spark()
        objects = client.list_objects_v2(Bucket=bucket, Prefix=key).get("Contents", [])
        if objects:
            client.delete_objects(Bucket=bucket, Delete={
                "Objects": [{"Key": item["Key"]} for item in objects]
            })


def test_spark_jdbc_round_trip_to_postgresql():
    table = f"metropulse_it_{uuid.uuid4().hex[:16]}"
    config = _db_config()
    url = f"jdbc:postgresql://{config['host']}:{config['port']}/{config['dbname']}"
    properties = {
        "user": config["user"],
        "password": config["password"],
        "driver": "org.postgresql.Driver",
        "options": "-c TimeZone=UTC",
    }
    spark = get_spark("MetroPulse-Integration-JDBC")
    try:
        frame = spark.createDataFrame([(10, "trip"), (20, "weather")], ["id", "record_type"])
        frame.write.mode("overwrite").jdbc(url, f"public.{table}", properties=properties)
        rows = spark.read.jdbc(url, f"public.{table}", properties=properties).count()
        assert rows == 2
    finally:
        stop_spark()
        with psycopg.connect(**config) as connection:
            connection.execute(f'DROP TABLE IF EXISTS public."{table}"')
