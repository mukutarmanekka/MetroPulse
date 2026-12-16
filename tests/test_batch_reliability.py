from datetime import date

from src.operations.batch import (
    periods_between,
    reconciliation_matches,
    source_version_changed,
)


def test_month_selection_includes_each_touched_month_once():
    assert periods_between(date(2024, 1, 31), date(2024, 3, 1)) == [
        "2024-01", "2024-02", "2024-03"
    ]


def test_month_selection_rejects_reversed_range():
    try:
        periods_between(date(2024, 2, 1), date(2024, 1, 31))
    except ValueError as exc:
        assert "earlier" in str(exc)
    else:
        raise AssertionError("reversed date range should fail")


def test_source_manifest_skips_only_same_successful_object_version():
    head = {"etag": "abc123", "size": 4096}
    assert not source_version_changed(("abc123", 4096, "SUCCEEDED"), head)
    assert source_version_changed(("old", 4096, "SUCCEEDED"), head)
    assert source_version_changed(("abc123", 1, "SUCCEEDED"), head)
    assert source_version_changed(("abc123", 4096, "FAILED"), head)
    assert source_version_changed(("abc123", 4096, "SUCCEEDED"), head, force=True)
    assert source_version_changed(None, head)


def test_monthly_source_key_selection_uses_configured_period_and_template(monkeypatch):
    from src.operations.batch import source_key_for

    monkeypatch.setenv("TLC_REPORTING_PERIOD", "2024-01")
    monkeypatch.setenv("TLC_SOURCE_KEY", "custom/january.parquet")
    monkeypatch.delenv("TLC_SOURCE_KEY_TEMPLATE", raising=False)
    assert source_key_for("2024-01", 3) == "custom/january.parquet"
    assert source_key_for("2024-02", 3) == (
        "raw/tlc/yellow/2024-02/yellow_tripdata_2024-02.parquet"
    )
    monkeypatch.setenv(
        "TLC_SOURCE_KEY_TEMPLATE",
        "incoming/{period}/trips.parquet",
    )
    assert source_key_for("2024-02", 3) == "incoming/2024-02/trips.parquet"


def test_failure_injection_requires_explicit_test_opt_in(monkeypatch):
    from src.operations.batch import maybe_test_failpoint

    monkeypatch.setenv("METROPULSE_TEST_FAIL_AFTER_STAGE", "load_trip_facts")
    monkeypatch.delenv("METROPULSE_ENABLE_TEST_FAILPOINTS", raising=False)
    maybe_test_failpoint("load_trip_facts")
    monkeypatch.setenv("METROPULSE_ENABLE_TEST_FAILPOINTS", "1")
    try:
        maybe_test_failpoint("load_trip_facts")
    except RuntimeError as exc:
        assert "Intentional test failpoint" in str(exc)
    else:
        raise AssertionError("enabled failpoint should raise")


def test_reconciliation_requires_source_silver_and_warehouse_to_balance():
    assert reconciliation_matches(110, 100, 95, 5, 95)
    assert not reconciliation_matches(110, 100, 95, 5, 94)
    assert not reconciliation_matches(99, 100, 95, 5, 95)
    assert reconciliation_matches(110, 100, 95, 5, 95, 24, 24)
    assert not reconciliation_matches(110, 100, 95, 5, 95, 24, 23)
