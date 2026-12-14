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
    hadoop_aws_version = os.getenv("HADOOP_AWS_VERSION", "3.4.1")
    postgres_jdbc_version = os.getenv("POSTGRES_JDBC_VERSION", "42.7.7")
    packages = ",".join([
        f"org.apache.hadoop:hadoop-aws:{hadoop_aws_version}",
        f"org.postgresql:postgresql:{postgres_jdbc_version}",
    ])

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", packages)
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    return builder.getOrCreate()


def stop_spark() -> None:
    if get_spark.cache_info().currsize:
        get_spark().stop()
        get_spark.cache_clear()
