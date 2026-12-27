use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use mage::prelude::*;

/// Counts the rows of a Parquet file. The number is written in the metadata of the file, so we
/// don't have to read the data.
fn count_rows(path: &Path) -> Result<usize> {
    Ok(ParquetReader::new(File::open(path)?).num_rows()?)
}

/// Writes a query to a Parquet file, one batch of rows at a time. The complete result is never in
/// your RAM. In Python this is the sink_parquet() of a LazyFrame.
fn sink_parquet(data: LazyFrame, path: &Path) -> Result<()> {
    data.sink(
        SinkDestination::File {
            target: SinkTarget::Path(PlRefPath::try_from_path(path)?),
        },
        FileWriteFormat::Parquet(Arc::new(ParquetWriteOptions::default())),
        UnifiedSinkArgs::default(),
    )?
    .collect_with_engine(Engine::Streaming)
    .with_context(|| format!("Writing {}", path.display()))?;
    Ok(())
}

/// Stores the sales in Parquet files, one per month: year=2026/month=11/data.parquet
///
/// Folders with names like year=2026 follow a convention that comes from Apache Hive. DuckDB,
/// Polars, Spark and Arrow understand it: they give you year and month as two more columns, and when
/// you filter by them they don't open the folders you don't need.
///
/// If a month is already stored, we replace its file. You can run the pipeline once or ten times,
/// and you will always end up with the same files.
///
/// Returns one row per month written, with its first and last day, its number of rows and its file.
fn export_data(data: LazyFrame, vars: Vars) -> Result<DataFrame> {
    let table_dir: PathBuf = vars.get("TABLE_DIR")?;

    let mut months = data
        .clone()
        .group_by([col("ordered_on").dt().truncate(lit("1mo")).alias("month")])
        .agg([
            col("ordered_on").min().alias("first_day"),
            col("ordered_on").max().alias("last_day"),
            len().cast(DataType::Int64).alias("rows"),
        ])
        .sort(["month"], SortMultipleOptions::default())
        .collect_with_engine(Engine::Streaming)
        .context("Listing the months")?
        .unwrap_single();

    let rows = months.column("rows")?.i64()?.sum().unwrap_or(0);
    if rows == 0 {
        println!("There is nothing new to store.");
    } else {
        println!("Storing {rows} rows, month by month.");
    }

    let mut files = Vec::with_capacity(months.height());
    let mut bytes = 0;
    for (first_day, last_day) in months
        .column("first_day")?
        .date()?
        .as_date_iter()
        .zip(months.column("last_day")?.date()?.as_date_iter())
    {
        let (Some(first_day), Some(last_day)) = (first_day, last_day) else {
            bail!("There are sales without a date");
        };
        // The month goes without a leading zero (the - in %-m). DuckDB takes month=01 for a text, and
        // month=1 for a number, and with numbers you can write a filter like month <= 6.
        let path = table_dir
            .join(first_day.format("year=%Y/month=%-m").to_string())
            .join("data.parquet");

        // A Parquet file is divided into groups of rows, and it has the first and the last date of
        // each group written in its metadata. We ask for a range of dates, so Polars reads only the
        // groups of this month. If we asked for month(ordered_on) == 11, it would read the whole
        // file for each month.
        let sales = data.clone().filter(
            col("ordered_on")
                .gt_eq(lit(first_day))
                .and(col("ordered_on").lt_eq(lit(last_day))),
        );

        // We write to a temporary file, and rename() puts it in its place in a single step. If you
        // query the data while the pipeline runs, you always find complete months.
        let unfinished = path.with_extension("tmp");
        fs::create_dir_all(path.parent().unwrap_or(&table_dir))?;
        sink_parquet(sales, &unfinished)?;
        fs::rename(&unfinished, &path)?;
        bytes += path.metadata()?.len();
        files.push(path.to_string_lossy().into_owned());
    }

    if !files.is_empty() {
        println!(
            "Done! {} monthly files ({} MB) in {}.",
            files.len(),
            bytes / 1_000_000,
            table_dir.display()
        );
    }
    months.with_column(Column::new("file".into(), files))?;
    Ok(months)
}

/// Each file has as many rows as its month had in the data.
fn test_no_rows_lost(files: &DataFrame) -> Result<()> {
    let rows = files.column("rows")?.i64()?;
    let names = files.column("file")?.str()?;
    for (rows, file) in rows.iter().zip(names.iter()) {
        let (Some(rows), Some(file)) = (rows, file) else {
            bail!("A month has no file");
        };
        let stored = count_rows(Path::new(file))?;
        ensure!(
            i64::try_from(stored)? == rows,
            "{file} should have {rows} rows, and it has {stored}"
        );
    }
    Ok(())
}
