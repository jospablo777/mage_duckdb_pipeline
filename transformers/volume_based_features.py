import polars as pl
from utils.progress import report
if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

ML_PER_LITER = 1000


@transformer
def transform_volume(data, *args, **kwargs):
    """
    Ingests data from the upstream parent block and creates new volume related variables.

    We compute the liters ourselves, with the size of the bottle and the number of bottles. The API
    has its own sales_liters, but between November 2025 and January 2026 it lost its decimals: six
    bottles of 750 mL are 4.5 liters, and there you will find 4.

    New variables:
        total_volume_ordered_L (Float64): total volume ordered of the product, in liters.
        volume_to_revenue_ratio (Float64): indicates how much volume was sold per dollar earned.

    Args:
        data (pl.LazyFrame): the output from the upstream parent block.

    Returns:
        pl.LazyFrame: the same rows, with the new variables added.
    """
    liters = pl.col("bottle_volume_ml") * pl.col("sales_bottles") / ML_PER_LITER
    dollars = pl.col("sales_dollars")

    data = data.with_columns(
        # Volume ordered
        liters.alias("total_volume_ordered_L"),
        # Volume/revenue ratio. Some rows have zero dollars, and there we leave a null.
        pl.when(dollars != 0).then(liters / dollars).alias("volume_to_revenue_ratio"),
    )

    report("Computing the volume-based features.", **kwargs)
    return data


@test
def test_total_volume_col(output, *args) -> None:
    """
    The new total_volume_ordered_L column is a decimal number.
    """
    dtype = output.collect_schema()["total_volume_ordered_L"]
    assert dtype == pl.Float64, f"total_volume_ordered_L should be Float64, got {dtype}"


@test
def test_volume_to_revenue_is_finite(output, *args) -> None:
    """
    We didn't divide by zero dollars in any row.
    """
    infinite = output.select(pl.col("volume_to_revenue_ratio").is_infinite().sum()).collect().item()
    assert infinite == 0, f"{infinite:,} rows have an infinite volume to revenue ratio"


@test
def test_total_volume_matches_api(output, *args) -> None:
    """
    Our liters are close to the ones the API publishes. We accept a difference of 5 % in the total,
    enough for the months that lost their decimals.
    """
    ours, published = output.select(
        pl.col("total_volume_ordered_L").sum(), pl.col("sales_liters").sum()
    ).collect().row(0)
    assert abs(ours - published) <= 0.05 * abs(ours), f"We computed {ours:,.0f} L and the API has {published:,.0f} L"
