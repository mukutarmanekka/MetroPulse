import hashlib
import os
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()


def ensure_bucket(client, bucket: str) -> None:
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code not in {"404", "NoSuchBucket", "NotFound"}:
            raise
        client.create_bucket(Bucket=bucket)


def upload_file(client, bucket: str, local_path: Path, object_key: str) -> None:
    if not local_path.is_file():
        raise FileNotFoundError(f"Dataset not found: {local_path}")
    digest = hashlib.sha256()
    with local_path.open("rb") as source:
        for chunk in iter(lambda: source.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    checksum = digest.hexdigest()
    try:
        existing = client.head_object(Bucket=bucket, Key=object_key)
        if existing.get("Metadata", {}).get("source-sha256") == checksum:
            print(f"UNCHANGED s3://{bucket}/{object_key}")
            return
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code not in {"404", "NoSuchKey", "NotFound"}:
            raise
    client.upload_file(
        str(local_path), bucket, object_key,
        ExtraArgs={"Metadata": {"source-sha256": checksum}},
    )
    print(f"UPLOADED s3://{bucket}/{object_key} sha256={checksum}")


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "metropulse"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", ""),
        region_name=os.getenv("S3_REGION", "us-east-1"),
        config=Config(s3={"addressing_style": "path"}),
    )


def main() -> None:
    bucket = os.getenv("BRONZE_BUCKET", "bronze")
    period = os.getenv("TLC_REPORTING_PERIOD", "2024-01")
    trip_file = Path(os.getenv("TLC_TRIP_FILE", f"data/raw/tlc/yellow_tripdata_{period}.parquet"))
    zone_file = Path(os.getenv("TLC_ZONE_FILE", "data/raw/tlc/taxi_zone_lookup.csv"))
    trip_key = os.getenv("TLC_SOURCE_KEY", f"raw/tlc/yellow/{period}/{trip_file.name}")
    zone_key = os.getenv("TLC_ZONE_KEY", "raw/zones/taxi_zone_lookup.csv")

    client = get_s3_client()
    ensure_bucket(client, bucket)
    upload_file(client, bucket, trip_file, trip_key)
    upload_file(client, bucket, zone_file, zone_key)


if __name__ == "__main__":
    main()
