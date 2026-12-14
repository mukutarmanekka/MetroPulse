import os
from pathlib import Path

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()


def ensure_bucket(client, bucket: str) -> None:
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError:
        client.create_bucket(Bucket=bucket)


def upload_file(client, bucket: str, local_path: Path, object_key: str) -> None:
    if not local_path.is_file():
        raise FileNotFoundError(f"Dataset not found: {local_path}")
    client.upload_file(str(local_path), bucket, object_key)
    print(f"UPLOADED s3://{bucket}/{object_key}")


def main() -> None:
    endpoint = os.getenv("S3_ENDPOINT", "http://localhost:9000")
    bucket = os.getenv("MINIO_BUCKET", "metropulse")
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "metropulse"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", ""),
        region_name=os.getenv("S3_REGION", "us-east-1"),
    )
    ensure_bucket(client, bucket)

    trip_file = Path(os.getenv("TLC_TRIP_FILE", "data/raw/tlc/yellow_tripdata_2026-09.parquet"))
    zone_file = Path(os.getenv("TLC_ZONE_FILE", "data/raw/tlc/taxi_zone_lookup.csv"))

    upload_file(client, bucket, trip_file, f"bronze/tlc/yellow_taxi/{trip_file.name}")
    upload_file(client, bucket, zone_file, f"bronze/tlc/reference/{zone_file.name}")


if __name__ == "__main__":
    main()
