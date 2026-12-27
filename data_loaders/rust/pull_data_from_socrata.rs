use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use ::zip::ZipArchive;
use mage::prelude::*;
use reqwest::blocking::Client;

/// The raw data lands here, one Parquet file per year. If something interrupts your run (the
/// Wi-Fi, a closed laptop, it happens to all of us), the years that already landed stay here, and
/// the next run continues from them. The Python pipeline uses the same folder, so each pipeline
/// can continue the work of the other.
const RAW_DIR: &str = "data/raw";

/// A year is almost 500 MB. We download it in chunks of 1 MB, so that is all the RAM it needs.
const CHUNK_SIZE: usize = 1024 * 1024;

/// Our computer spends the download waiting, so we can wait for three years at once. How much time
/// you gain depends on your internet connection. Mine has around 90 Mbps, and one download is
/// enough to fill them. If yours is faster, you will notice the difference.
const DOWNLOADS_AT_A_TIME: usize = 3;

/// Converting a year is the opposite: Polars keeps your cores busy, and it needs around 0.8 GB of
/// RAM. Our threads take turns to convert, so we never need that memory three times.
static CONVERSION_TURN: Mutex<()> = Mutex::new(());

/// A Parquet file is divided into groups of rows. Polars reads up to 512 groups ahead of the blocks
/// that use them, so smaller groups mean less RAM. With its default, around 80,000 rows, this
/// pipeline needed 2.3 GB, and with 40,000 it needs 0.8 GB.
const ROWS_PER_GROUP: usize = 40_000;

/// How many times we try to fetch a year, and how long we wait after the first failure
const ATTEMPTS: u32 = 4;
const FIRST_WAIT: Duration = Duration::from_secs(30);

/// A year we have to fetch
struct Year {
    year: i64,
    /// The number of rows the API announces
    rows: usize,
    url: String,
}

impl Year {
    /// The file where the raw data of the year lands.
    fn raw_file(&self) -> PathBuf {
        Path::new(RAW_DIR).join(format!("iowa_liquor_sales_{}.parquet", self.year))
    }

    /// Tells if we already have the raw data of the year, with all the rows the API announces.
    fn has_landed(&self) -> Result<bool> {
        let file = self.raw_file();
        Ok(file.try_exists()? && count_rows(&file)? == self.rows)
    }
}

/// Tells you how the downloads are going, with a line for every 5 % of the rows.
///
/// The API doesn't say how many bytes a file has, but it does say how many rows. In a CSV file
/// each row is a line, so we count the line breaks to know how much is left.
struct Progress {
    total: usize,
    /// How many rows we have of each year. Our three threads share this map, and the Mutex makes
    /// sure that only one of them writes at a time.
    rows: Mutex<BTreeMap<i64, usize>>,
    start: Instant,
}

impl Progress {
    fn update(&self, year: i64, rows_of_year: usize) {
        let mut rows = self.rows.lock().unwrap_or_else(PoisonError::into_inner);
        let before: usize = rows.values().sum();
        rows.insert(year, rows_of_year);
        let now: usize = rows.values().sum();

        let percent = |rows: usize| 100 * rows / self.total;
        if percent(now) / 5 > percent(before) / 5 {
            let left = self.start.elapsed().as_secs_f64() * (self.total as f64 / now as f64 - 1.0);
            println!(
                "{:3} %  {:.1} of {:.1} million rows, {:.1} minutes left.",
                percent(now),
                now as f64 / 1e6,
                self.total as f64 / 1e6,
                left.max(0.0) / 60.0,
            );
        }
    }
}

/// Counts the rows of a Parquet file. The number is written in the metadata of the file, so we
/// don't have to read the data.
fn count_rows(path: &Path) -> Result<usize> {
    Ok(ParquetReader::new(File::open(path)?).num_rows()?)
}

/// Downloads a year chunk by chunk, and counts the rows that come in each chunk.
fn download(client: &Client, year: &Year, path: &Path, progress: &Progress) -> Result<()> {
    let mut response = client.get(&year.url).send()?.error_for_status()?;
    let mut file = File::create(path)?;
    let mut chunk = Vec::with_capacity(CHUNK_SIZE);
    let mut rows = 0;
    while response
        .by_ref()
        .take(CHUNK_SIZE as u64)
        .read_to_end(&mut chunk)
        .with_context(|| format!("Downloading {}", year.url))?
        > 0
    {
        file.write_all(&chunk)?;
        rows += chunk.iter().filter(|&&byte| byte == b'\n').count();
        progress.update(year.year, rows);
        chunk.clear();
    }
    Ok(())
}

/// Extracts the files of a zip archive.
fn unzip(archive: &Path, folder: &Path) -> Result<()> {
    let mut archive = ZipArchive::new(File::open(archive)?)?;
    for index in 0..archive.len() {
        let mut source = archive.by_index(index)?;
        // Someone could name a file ../../something to write outside of our folder. For a name
        // like that, enclosed_name() gives None and we stop.
        let name = source
            .enclosed_name()
            .context("The archive has a file with an unsafe name")?;
        let mut file = BufWriter::with_capacity(CHUNK_SIZE, File::create(folder.join(name))?);
        io::copy(&mut source, &mut file)?;
        file.into_inner()?;
    }
    Ok(())
}

/// Writes a query to a Parquet file, one batch of rows at a time. The complete result is never in
/// your RAM. In Python this is the sink_parquet() of a LazyFrame.
fn sink_parquet(data: LazyFrame, path: &Path) -> Result<()> {
    let options = ParquetWriteOptions {
        row_group_size: Some(ROWS_PER_GROUP),
        ..Default::default()
    };
    data.sink(
        SinkDestination::File {
            target: SinkTarget::Path(PlRefPath::try_from_path(path)?),
        },
        FileWriteFormat::Parquet(Arc::new(options)),
        UnifiedSinkArgs::default(),
    )?
    .collect_with_engine(Engine::Streaming)
    .with_context(|| format!("Writing {}", path.display()))?;
    Ok(())
}

/// Downloads the sales of one year and lands them as a Parquet file.
fn fetch_year(client: &Client, year: &Year, schema: &SchemaRef, progress: &Progress) -> Result<()> {
    // We work in a separate folder until the year is complete. If a run stops in the middle, the
    // folder stays there with half a year in it, so we start again with a clean one.
    let unfinished = Path::new(RAW_DIR).join(format!("unfinished_{}", year.year));
    if unfinished.try_exists()? {
        fs::remove_dir_all(&unfinished)?;
    }
    fs::create_dir(&unfinished)?;

    let archive = unfinished.join("rows.zip");
    download(client, year, &archive, progress)?;

    let parquet = unfinished.join("rows.parquet");
    {
        // Our turn ends when _turn goes out of scope, at the closing brace. That includes the
        // case in which something fails here, so the other threads never wait forever.
        let _turn = CONVERSION_TURN
            .lock()
            .unwrap_or_else(PoisonError::into_inner);

        // Inside the archive, the year is split into several CSV files. Polars reads them as one.
        unzip(&archive, &unfinished)?;
        fs::remove_file(&archive)?;
        let sales = LazyCsvReader::new(PlRefPath::try_from_path(&unfinished.join("*.csv"))?)
            .with_has_header(true)
            .with_schema(Some(schema.clone()))
            .finish()?;
        sink_parquet(sales, &parquet)?;
    }

    // A connection that breaks early can look like a download that ended well, so we compare the
    // number of rows before we trust the file.
    let fetched = count_rows(&parquet)?;
    ensure!(
        fetched == year.rows,
        "The API announces {} rows for {}, but we got {fetched}",
        year.rows,
        year.year,
    );

    fs::rename(&parquet, year.raw_file())?;
    fs::remove_dir_all(&unfinished)?;
    println!("{}: {} rows landed.", year.year, year.rows);
    Ok(())
}

/// Runs a task again when it fails, and waits twice as long each time.
///
/// In the Python pipeline, MageML does this for us: it runs the block again. Here the block is
/// part of a compiled chain, and MageML would have to run the seven blocks again. So we retry only
/// the year that failed.
fn with_retries(task: impl Fn() -> Result<()>) -> Result<()> {
    let mut wait = FIRST_WAIT;
    for attempt in 1..ATTEMPTS {
        let Err(error) = task() else {
            return Ok(());
        };
        println!("Attempt {attempt} of {ATTEMPTS} failed: {error:#}. We try again in {wait:?}.");
        thread::sleep(wait);
        wait *= 2;
    }
    task()
}

/// Fetches the years, three at a time.
fn fetch_years(years: &[&Year], schema: &SchemaRef) -> Result<()> {
    // We give up if the API takes more than 10 seconds to connect, or if it sends nothing for 2
    // minutes. Without a timeout, a lost connection would leave us waiting forever.
    //
    // With HTTP/2 our three years would share one connection and advance at the same pace, so all of
    // them would land late. With HTTP/1 each year has its own connection, and some land earlier. A
    // year that landed is a year you don't lose if the run stops.
    let client = Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(120))
        .http1_only()
        .build()?;
    let progress = Progress {
        total: years.iter().map(|year| year.rows).sum(),
        rows: Mutex::default(),
        start: Instant::now(),
    };
    let next = AtomicUsize::new(0);

    // The threads of a scope can borrow our variables, because the scope doesn't end until all
    // its threads do. The compiler checks it for us.
    thread::scope(|scope| {
        let threads: Vec<_> = (0..DOWNLOADS_AT_A_TIME)
            .map(|_| {
                scope.spawn(|| -> Result<()> {
                    // Each thread takes the next year of the list, until there are none left
                    while let Some(year) = years.get(next.fetch_add(1, Ordering::Relaxed)) {
                        with_retries(|| fetch_year(&client, year, schema, &progress))?;
                    }
                    Ok(())
                })
            })
            .collect();
        for thread in threads {
            thread
                .join()
                .map_err(|_| anyhow!("A download thread panicked"))??;
        }
        Ok(())
    })
}

/// Pulls from the Iowa Data Hub the years we are missing, or that have changed.
///
/// To know which ones, we compare how many rows each year has in the API and in our local data.
/// If the numbers are different, we fetch the year again. This simple rule covers a first load, a
/// load that was interrupted, the new month Iowa publishes for the current year, and a year in
/// which they added or removed invoices.
///
/// Returns the sales of the years we fetched. The table has no rows when we are up to date.
fn load_data(
    schema: DataFrame,
    records_per_year: LazyFrame,
    local_records: LazyFrame,
    vars: Vars,
) -> Result<LazyFrame> {
    let domain: String = vars.get("DOMAIN")?;
    // By default we take every year. If you only want to try the pipeline, take one or two:
    // --var YEARS_PER_RUN=1
    let years_per_run: IdxSize = vars.get("YEARS_PER_RUN")?;

    let pending = records_per_year
        .join(
            local_records,
            [col("year")],
            [col("year")],
            JoinArgs::new(JoinType::Left).with_suffix(Some("_in_db".into())),
        )
        .filter(col("rows").neq(col("rows_in_db").fill_null(lit(0))))
        .sort(["year"], SortMultipleOptions::default())
        .limit(years_per_run)
        .collect()?;

    if pending.height() == 0 {
        println!("Your local data is up to date.");
        return Ok(schema.lazy());
    }

    let mut years = Vec::with_capacity(pending.height());
    for ((year, rows), id) in pending
        .column("year")?
        .i64()?
        .iter()
        .zip(pending.column("rows")?.i64()?.iter())
        .zip(pending.column("dataset_id")?.i64()?.iter())
    {
        let (Some(year), Some(rows), Some(id)) = (year, rows, id) else {
            bail!("The catalog has a year without row count or id");
        };
        years.push(Year {
            year,
            rows: usize::try_from(rows)?,
            url: format!("https://{domain}/api/v1/datasets/{id}/rows.csv"),
        });
    }

    // Report to the user which years we will be working with
    let names: Vec<String> = years.iter().map(|year| year.year.to_string()).collect();
    println!("Years to be fetched: {}.", names.join(", "));

    fs::create_dir_all(RAW_DIR)?;
    let mut to_download = Vec::new();
    for year in &years {
        if !year.has_landed()? {
            to_download.push(year);
        }
    }
    let landed = years.len() - to_download.len();
    if landed > 0 {
        println!("{landed} of them landed in an earlier run, so we don't download them again.");
    }
    fetch_years(&to_download, schema.schema())?;

    let files: Vec<PlRefPath> = years
        .iter()
        .map(|year| PlRefPath::try_from_path(&year.raw_file()))
        .collect::<PolarsResult<_>>()?;
    Ok(LazyFrame::scan_parquet_files(
        files.into(),
        ScanArgsParquet::default(),
    )?)
}
