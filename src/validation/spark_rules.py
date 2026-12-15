from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def deduplicate_source_rows(dataframe: DataFrame, hash_column: str = "source_record_hash") -> DataFrame:
    """Keep one Silver row for each deterministic source-record hash."""
    if hash_column not in dataframe.columns:
        raise ValueError(f"Missing deduplication key: {hash_column}")
    return dataframe.dropDuplicates([hash_column])


def valid_timestamp_condition(pickup_column: str, dropoff_column: str):
    """Return a Spark condition for non-null, chronologically valid trip timestamps."""
    pickup = F.col(pickup_column)
    dropoff = F.col(dropoff_column)
    return pickup.isNotNull() & dropoff.isNotNull() & (dropoff >= pickup)


def out_of_period_condition(pickup_column: str, reporting_period: str):
    """Return a Spark condition for trips whose pickup month differs from the run period."""
    pickup = F.col(pickup_column)
    return pickup.isNotNull() & (F.date_format(pickup, "yyyy-MM") != F.lit(reporting_period))
