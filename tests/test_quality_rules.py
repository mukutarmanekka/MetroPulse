from datetime import datetime

from src.validation.quality_rules import (
    chronology_valid,
    distance_flags,
    financial_flags,
    is_out_of_period,
)


def test_distance_anomaly_thresholds():
    assert distance_flags(0) == (True, False)
    assert distance_flags(-1) == (True, False)
    assert distance_flags(100) == (False, False)
    assert distance_flags(101) == (True, False)
    assert distance_flags(1001) == (True, True)
    assert distance_flags(None) == (True, False)


def test_financial_values_are_flagged_not_rewritten():
    assert financial_flags(-2.5, -4.0) == (True, True)
    assert financial_flags(10.0, 12.0) == (False, False)
    assert financial_flags(None, None) == (True, True)


def test_timestamp_chronology():
    pickup = datetime(2024, 1, 1, 10, 0)
    dropoff = datetime(2024, 1, 1, 10, 15)
    assert chronology_valid(pickup, dropoff)
    assert not chronology_valid(dropoff, pickup)
    assert not chronology_valid(pickup, None)


def test_reporting_period_uses_pickup_month():
    pickup = datetime(2024, 2, 1, 0, 0)
    assert is_out_of_period(pickup, "2024-01")
    assert not is_out_of_period(pickup, "2024-02")
