from datetime import datetime
from typing import Optional


def distance_flags(distance: Optional[float]) -> tuple[bool, bool]:
    if distance is None:
        return True, False
    return distance <= 0 or distance > 100, distance > 1000


def financial_flags(
    fare_amount: Optional[float],
    total_amount: Optional[float],
) -> tuple[bool, bool]:
    return (
        fare_amount is None or fare_amount < 0,
        total_amount is None or total_amount < 0,
    )


def chronology_valid(
    pickup: Optional[datetime],
    dropoff: Optional[datetime],
) -> bool:
    return pickup is not None and dropoff is not None and dropoff >= pickup


def is_out_of_period(pickup: Optional[datetime], reporting_period: str) -> bool:
    if pickup is None:
        return False
    return pickup.strftime("%Y-%m") != reporting_period
