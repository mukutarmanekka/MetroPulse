import os
from functools import lru_cache

from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv()


@lru_cache(maxsize=1)
def get_spark(app_name: str = "MetroPulse") -> SparkSession:
    endpoint = os.getenv("S3_ENDPOINT", "http://localhost:9000")
    access_key = os.getenv("S3_ACCESS_KEY", "metropulse")
    secret_key = os.getenv("S3_SECRET_KEY", "")
    region = os.getenv("S3_REGION", "us-east-1")
    master = os.getenv("SPARK_MASTER", "local[*]")
    hadoop_aws_version = os.getenv("HADOOP_AWS_VERSION", "3.5.0")

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.jars.packages",
            f"org.apache.hadoop:hadoop-aws:{hadoop_aws_version}",
        )
    )
    return builder.getOrCreate()


def stop_spark() -> None:
    spark = get_spark()
    spark.stop()
    get_spark.cache_clear()
