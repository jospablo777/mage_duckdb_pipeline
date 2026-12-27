import polars as pl
from utils.progress import report
if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

# Polars counts the days from Monday = 1 to Sunday = 7
SATURDAY = 6


@transformer
def transform_time(data, *args, **kwargs):
    """
    Ingests data from the upstream parent block and creates new time related variables.

    New variables:
        week_day (Int8): week day (Monday = 1 and Sunday = 7).
        is_weekend (Boolean): true when the day of the week is Saturday or Sunday.
        quarter (Int8): quarter of the year (Q1 = 1, Q2 = 2, ...).

    Args:
        data (pl.LazyFrame): the output from the upstream parent block.

    Returns:
        pl.LazyFrame: the same rows, with the new variables added.
    """
    week_day = pl.col("ordered_on").dt.weekday()

    data = data.with_columns(
        # Day of the week
        week_day.alias("week_day"),
        # Is it a weekend?
        (week_day >= SATURDAY).alias("is_weekend"),
        # Year quarter
        pl.col("ordered_on").dt.quarter().alias("quarter"),
    )

    report("Computing the time-based features.", **kwargs)
    return data


@test
def test_is_weekend_col(output, *args) -> None:
    """
    The new is_weekend column is true or false.
    """
    dtype = output.collect_schema()["is_weekend"]
    assert dtype == pl.Boolean, f"is_weekend should be Boolean, got {dtype}"


@test
def test_week_day_range(output, *args) -> None:
    """
    The days of the week go from 1 to 7.
    """
    wrong = output.select((~pl.col("week_day").is_between(1, 7)).sum()).collect().item()
    assert wrong == 0, f"{wrong:,} rows have a week_day outside 1 to 7"


@test
def test_quarter_range(output, *args) -> None:
    """
    A year has four quarters.
    """
    wrong = output.select((~pl.col("quarter").is_between(1, 4)).sum()).collect().item()
    assert wrong == 0, f"{wrong:,} rows have a quarter outside 1 to 4"
