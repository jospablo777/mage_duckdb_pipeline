use std::path::{Path, PathBuf};

use mage::prelude::*;

/// Counts the records per year in our local data.
///
/// Polars takes the year from the names of the folders, and the counts from the metadata of the
/// files. It doesn't have to read the sales, so the answer takes a few milliseconds. The Python
/// version of this block asks DuckDB, which does the same.
///
/// Returns one row per year, with its number of records (rows). The table is empty when there
/// is no local data yet.
fn custom(vars: Vars) -> Result<DataFrame> {
    let table_dir: PathBuf = vars.get("TABLE_DIR")?;

    if !has_data(&table_dir)? {
        println!("There is no local data yet, so this is our first load.");
        return Ok(DataFrame::empty_with_schema(&Schema::from_iter([
            Field::new("year".into(), DataType::Int64),
            Field::new("rows".into(), DataType::Int64),
        ])));
    }

    let files = PlRefPath::try_from_path(&table_dir.join("year=*/month=*/*.parquet"))?;
    let options = ScanArgsParquet {
        hive_options: HiveOptions::new_enabled(),
        ..Default::default()
    };
    let local_records = LazyFrame::scan_parquet(files, options)?
        .group_by([col("year").cast(DataType::Int64)])
        .agg([len().cast(DataType::Int64).alias("rows")])
        .sort(["year"], SortMultipleOptions::default())
        .collect()?;

    let rows = local_records.column("rows")?.i64()?.sum().unwrap_or(0);
    println!(
        "You already have {rows} rows in {} years.",
        local_records.height()
    );
    Ok(local_records)
}

/// Tells if the folder of our table has at least one year in it. If the folder doesn't exist, this
/// is our first load. Any other problem with the disk is an error and stops the pipeline: if we
/// took it for a first load, we would download everything again.
fn has_data(table_dir: &Path) -> Result<bool> {
    if !table_dir
        .try_exists()
        .with_context(|| format!("Looking for {}", table_dir.display()))?
    {
        return Ok(false);
    }
    for entry in table_dir
        .read_dir()
        .with_context(|| format!("Listing {}", table_dir.display()))?
    {
        if entry?.file_name().to_string_lossy().starts_with("year=") {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The next block joins this table with the records of the API, so the types of the columns must
/// be the same.
fn test_columns(output: &DataFrame) -> Result<()> {
    let types = output.dtypes();
    ensure!(
        types == [DataType::Int64, DataType::Int64],
        "Expected two Int64 columns, got {types:?}"
    );
    Ok(())
}

/// A repeated year would be downloaded twice.
fn test_one_row_per_year(output: &DataFrame) -> Result<()> {
    let repeated = output.height() - output.column("year")?.n_unique()?;
    ensure!(repeated == 0, "{repeated} years appear more than once");
    Ok(())
}
