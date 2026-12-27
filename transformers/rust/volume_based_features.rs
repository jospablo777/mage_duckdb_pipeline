use mage::prelude::*;

const ML_PER_LITER: f64 = 1000.0;

/// Ingests data from the upstream parent block and creates new volume related variables.
///
/// We compute the liters ourselves, with the size of the bottle and the number of bottles. The API
/// has its own sales_liters, but between November 2025 and January 2026 it lost its decimals: six
/// bottles of 750 mL are 4.5 liters, and there you will find 4.
///
/// New variables:
/// - total_volume_ordered_L (Float64): total volume ordered of the product, in liters.
/// - volume_to_revenue_ratio (Float64): indicates how much volume was sold per dollar earned.
fn transform(data: LazyFrame) -> Result<LazyFrame> {
    let liters = || col("bottle_volume_ml") * col("sales_bottles") / lit(ML_PER_LITER);
    let dollars = || col("sales_dollars");

    let data = data.with_columns([
        // Volume ordered
        liters().alias("total_volume_ordered_L"),
        // Volume/revenue ratio. Some rows have zero dollars, and there we leave a null.
        when(dollars().neq(lit(0)))
            .then(liters() / dollars())
            .otherwise(lit(NULL))
            .alias("volume_to_revenue_ratio"),
    ]);

    println!("Computing the volume-based features.");
    Ok(data)
}
