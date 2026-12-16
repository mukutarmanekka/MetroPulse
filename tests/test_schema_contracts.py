from src.validation.schema_contracts import (
    validate_tlc_schema,
    validate_weather_schema,
)


def test_tlc_schema_contract_detects_missing_and_unexpected_fields():
    missing, unexpected = validate_tlc_schema([
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "trip_distance",
        "fare_amount",
        "new_upstream_field",
    ])
    assert missing == []
    assert unexpected == ["new_upstream_field"]


def test_tlc_schema_contract_rejects_missing_required_fields():
    missing, unexpected = validate_tlc_schema(["VendorID", "PULocationID"])
    assert "tpep_pickup_datetime" in missing
    assert "fare_amount" in missing
    assert unexpected == []


def test_weather_schema_contract_checks_top_level_and_hourly_fields():
    top_missing, hourly_missing, unexpected = validate_weather_schema(
        ["latitude", "longitude", "hourly", "unexpected"],
        ["time", "temperature_2m", "relative_humidity_2m"],
    )
    assert top_missing == []
    assert "precipitation" in hourly_missing
    assert unexpected == ["unexpected"]


def test_weather_schema_contract_reports_missing_hourly_object():
    top_missing, _, _ = validate_weather_schema(["latitude", "longitude"], [])
    assert top_missing == ["hourly"]
