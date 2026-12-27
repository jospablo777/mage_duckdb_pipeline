use mage::prelude::*;

/// Polars counts the days from Monday = 1 to Sunday = 7
const SATURDAY: i32 = 6;

/// Ingests data from the upstream parent block and creates new time related variables.
///
/// New variables:
/// - week_day (Int8): week day (Monday = 1 and Sunday = 7).
/// - is_weekend (Boolean): true when the day of the week is Saturday or Sunday.
/// - quarter (Int8): quarter of the year (Q1 = 1, Q2 = 2, ...).
fn transform(data: LazyFrame) -> Result<LazyFrame> {
    let week_day = || col("ordered_on").dt().weekday();

    let data = data.with_columns([
        // Day of the week
        week_day().alias("week_day"),
        // Is it a weekend?
        week_day().gt_eq(lit(SATURDAY)).alias("is_weekend"),
        // Year quarter
        col("ordered_on").dt().quarter().alias("quarter"),
    ]);

    println!("Computing the time-based features.");
    Ok(data)
}
