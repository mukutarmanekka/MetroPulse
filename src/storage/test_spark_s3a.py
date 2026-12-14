import os

from dotenv import load_dotenv

from src.storage.spark_session import get_spark

load_dotenv()


def main() -> None:
    bucket = os.getenv("S3A_TEST_BUCKET", "metropulse")
    spark = get_spark("MetroPulse-S3A-Connectivity-Test")
    test_path = f"s3a://{bucket}/_connectivity_test"

    spark.range(5).write.mode("overwrite").parquet(test_path)
    rows = spark.read.parquet(test_path).count()
    print(f"S3A_WRITE_READ_ROWS={rows}")
    print(f"S3A_TEST_PATH={test_path}")
    print("S3A_CONNECTIVITY=SUCCESS" if rows == 5 else "S3A_CONNECTIVITY=FAILED")
    spark.stop()


if __name__ == "__main__":
    main()
