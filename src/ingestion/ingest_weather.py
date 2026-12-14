import os
from pathlib import Path

from dotenv import load_dotenv

from src.ingestion.ingest_tlc import ensure_bucket, get_s3_client, upload_file

load_dotenv()


def main() -> None:
    bucket = os.getenv("BRONZE_BUCKET", "bronze")
    source_file = Path(os.getenv(
        "WEATHER_SOURCE_FILE",
        "data/raw/weather/open_meteo_nyc_2024-01-01_2024-03-31.json",
    ))
    object_key = os.getenv(
        "WEATHER_SOURCE_KEY",
        "raw/weather/open_meteo_nyc_2024-01-01_2024-03-31.json",
    )
    client = get_s3_client()
    ensure_bucket(client, bucket)
    upload_file(client, bucket, source_file, object_key)


if __name__ == "__main__":
    main()
