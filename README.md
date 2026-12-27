<p align="center">
  <img src="communication/img/favicon_v2.png" width="150" alt="A yellow duck with a wizard hat, blue with yellow stars">
</p>

# Iowa Data Hub to DuckDB: building a data pipeline with MageML, Polars, and Rust

This project shows how to build a data pipeline that runs on your own computer. It takes the liquor sales of Iowa from the API of the state, transforms them, and stores them in Parquet files that you can query with DuckDB. That's 35.5 million rows, and the pipeline needs around 1 GB of RAM.

You will find the same pipeline twice, in Python and in Rust, so you can compare them block by block. The project is for data analysts, analytics engineers, and data engineers who want to learn how to ingest, transform, store, and analyze a large open data set.

In this [in-depth tutorial](https://jospablo777.github.io/mage_duckdb_pipeline/data_pipeline_mage.html) I explain how to build it, step by step.

> [!NOTE]
> This project was updated in December 2026, for two reasons:
>
> 1. The State of Iowa retired the Socrata Open Data API (SODA) that we used to get the data, and [moved everything](https://dom.iowa.gov/news/2026-05-19/iowa-open-data-moving-google) to the new [Iowa Data Hub](https://data.iowa.gov/). The original pipeline couldn't find its data anymore.
> 2. We moved the project from Mage to [MageML](https://github.com/jospablo777/mage-ml), a modern platform based on Mage that works with the current versions of Python, Polars, and pandas.
>
> The [original code](https://github.com/jospablo777/mage_duckdb_pipeline/tree/30ef058) is still in the history of the repository.

## The tools

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="communication/img/diagrams/tools-dark.svg">
  <img src="communication/img/diagrams/tools-light.svg" alt="The Iowa Data Hub feeds three phases: ingestion with Python and Rust, transformation with Polars, and serving with DuckDB. Everything is stored in Parquet files and orchestrated by MageML. R and Python use the result.">
</picture>

- [MageML](https://github.com/jospablo777/mage-ml) is the data orchestrator. It runs the blocks in order, repeats the ones that fail, and keeps a record of every run.
- [Polars](https://polars.io/) transforms the data, in batches that fit in the memory of a laptop. We use it from Python and from Rust.
- [Apache Parquet](https://parquet.apache.org/) is the format of our files, one for each month of sales.
- [DuckDB](https://duckdb.org/) answers our SQL queries. It reads the Parquet files directly, so there is no database server to install.
- [uv](https://docs.astral.sh/uv/) installs Python and the exact versions of the packages.

## The pipeline

Both pipelines have the same ten blocks, and each block has a single task:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="communication/img/diagrams/dag-dark.svg">
  <img src="communication/img/diagrams/dag-light.svg" alt="The graph of the pipeline. Three blocks start: get_schema_from_metadata, soda_records_per_year and check_local_db. The three feed pull_data_from_socrata, and after it the other six blocks go one after the other.">
</picture>

| Block | What it does |
| --- | --- |
| `get_schema_from_metadata` | Asks the API for the columns and their types |
| `soda_records_per_year` | Asks the API how many rows each year has |
| `check_local_db` | Counts the rows that you already have |
| `pull_data_from_socrata` | Compares both counts, and downloads the years you are missing or that changed |
| `product_transformations` | Adds the type of liquor, the price and the size of the bottle, and if it's premium |
| `sales_and_price_related_metrics` | Adds the profit margin of the state, and the price per liter and per gallon |
| `volume_based_features` | Adds the liters sold, and how many liters each dollar bought |
| `time_based_features` | Adds the day of the week, the quarter, and if it was a weekend |
| `enforce_table_schema` | Gives the data the columns and the types of our table |
| `export_polars_to_parquet` | Stores the sales in Parquet files, one per month |

Some names still talk about Socrata. I kept them so you can compare each block with its original version.

## Get started

You need macOS or Linux, 10 GB of free disk, and [uv](https://docs.astral.sh/uv/). This command installs uv:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

Then clone the repository and create the environment:

```bash
git clone https://github.com/jospablo777/mage_duckdb_pipeline.git
cd mage_duckdb_pipeline
uv sync
```

You don't need `python -m venv` or `pip install`. `uv sync` creates the environment in `.venv/`, with the versions written in `uv.lock`, and it also installs Python if you don't have a compatible version.

### Run the pipeline

```bash
uv run mage run . socrata_iowa_liquor_pipeline
```

This command gets the complete data set, all the way to the monthly files. It tells you in which block you are and how long the download will take:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="communication/img/diagrams/terminal-dark.svg">
  <img src="communication/img/diagrams/terminal-light.svg" alt="The terminal during the first load. Four years have landed and three more are downloading, each with its progress bar. Another bar adds up all the years: 34%, 12 of 35.5 million rows, 7 minutes left.">
</picture>

The first load downloads 7 GB. With my connection of 90 Mbps it takes 12 minutes, and more than 11 of them are the download. If something interrupts the run, use the same command again. It continues from the years that landed in `data/raw`. When there is nothing new, the pipeline finishes in a second and a half.

If you want to stop it yourself, press `Ctrl+\`. MageML 0.9.9 ignores `Ctrl+C` until the current block ends.

You can also try the pipeline with a single year:

```bash
uv run mage run . socrata_iowa_liquor_pipeline --var YEARS_PER_RUN=1
```

### Run the Rust version

Install [Rust](https://rustup.rs/), and compile the blocks before the first run:

```bash
uv run mage rust build .
uv run mage run . socrata_iowa_liquor_pipeline_rust
```

The first time, the build compiles Polars too. It takes two minutes, up to 8 GB of RAM, and 6 GB of disk. After that, Rust only compiles the blocks that you change.

This pipeline stores its files in `data/iowa_liquor_sales_rust`. It shares `data/raw` with the Python one, so what you already downloaded works for both. Because of that, don't run them at the same time.

### Query the data

The pipeline stores each month in its own folder, like `year=2026/month=11`. DuckDB takes `year` and `month` from those names, and it only opens the files you ask for:

```python
import duckdb

duckdb.sql("""
    SELECT
        liquor_type,
        sum(sales_bottles) AS bottles,
        round(sum(sales_dollars)) AS dollars
    FROM 'data/iowa_liquor_sales/*/*/*.parquet'
    WHERE year = 2026 AND month = 11
    GROUP BY liquor_type
    ORDER BY bottles DESC
    LIMIT 5
""").show()
```

```text
┌─────────────┬─────────┬────────────┐
│ liquor_type │ bottles │  dollars   │
│   varchar   │ int128  │   double   │
├─────────────┼─────────┼────────────┤
│ Whisky      │  906363 │ 12637017.0 │
│ Vodka       │  691953 │  7439732.0 │
│ Other       │  269411 │  4511729.0 │
│ Rum         │  206031 │  3675757.0 │
│ Tequila     │  182366 │  3757807.0 │
└─────────────┴─────────┴────────────┘
```

### Open the user interface

```bash
uv run mage start .
```

MageML opens in your browser, in <http://localhost:6789>. The first time, sign in with the email `admin@admin.com` and the password `admin`, and change them in the settings. There you can edit the blocks, run them one by one, and read the logs of every run.

## What we gained with the update

I measured the original pipeline and the new ones with the same five years of sales, 10.7 million rows. The original one needed 36 GB of RAM. The new ones need around 1 GB, and they are ten times faster:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/data_pipeline_mage_files/figure-html/benchmark_results-2.png">
  <img src="docs/data_pipeline_mage_files/figure-html/benchmark_results-1.png" alt="Six bar charts. Time: 79.1 seconds the original, 7.5 Python, 7.4 Rust. Peak of RAM: 36.1, 1.1 and 0.8 GB. CPU time: 120, 46 and 37 seconds. Cores at work: 1.5, 6.1 and 5.0. Written to disk: 2.8, 6.3 and 4.9 GB. Size of the final table: 952, 269 and 266 MB.">
</picture>

The [benchmarks](benchmarks/README.md) folder has all the numbers, and the code to repeat the measurements on your computer.

## Useful commands

```bash
# Check that MageML has everything it needs
uv run mage doctor .

# See the graph of a pipeline
uv run mage pipelines graph . socrata_iowa_liquor_pipeline

# See your runs, and how long each block took in the run number 1
uv run mage runs list .
uv run mage run-timeline . 1

# Run the pipeline every day, while MageML is running (mage start)
uv run mage triggers create . socrata_iowa_liquor_pipeline \
    --name daily_update --schedule @daily --status active

# See how much disk MageML uses, and remove what is no longer needed
uv run mage storage show --project .
uv run mage storage clean --project .
```

MageML keeps the output of each block in `~/.mage_data`. After a full load with the Python pipeline, that is almost 5 GB.

To change the dependencies, let `uv` do it, so `pyproject.toml` and `uv.lock` always agree:

```bash
uv add package-name                                  # adds a package
uv remove package-name                               # removes it
uv lock --upgrade-package package-name && uv sync    # updates one package
uv lock --upgrade && uv sync                         # updates all of them

# Store the versions in requirements.txt, for those who prefer pip
uv export --no-hashes --no-header --no-annotate -o requirements.txt
```

There is no command for the tests, because they live inside the blocks, in functions with the `@test` decorator. MageML runs them each time it runs the block, and if one fails, the pipeline stops there. In the Rust pipeline, most of these checks are inside `enforce_table_schema`, and the tutorial explains why.

## Project structure

```text
mage_duckdb_pipeline/
├── pipelines/            # The two pipelines: their blocks, their order and their variables
│   ├── socrata_iowa_liquor_pipeline/
│   └── socrata_iowa_liquor_pipeline_rust/
├── data_loaders/         # Blocks that bring data
├── custom/               # The block that looks at the data you already have
├── transformers/         # Blocks that transform the data
├── data_exporters/       # The block that stores the result
├── utils/                # Code that our Python blocks share
├── rust/                 # The packages of the Rust blocks, and their versions
├── data/                 # The data you download and the result. Git ignores both
├── benchmarks/           # The comparison between the original pipeline and the new ones
├── communication/        # The Quarto source of the tutorial, its charts and its diagrams
├── docs/                 # The website with the tutorial
├── metadata.yaml         # Settings of the MageML project
├── pyproject.toml        # The Python packages we ask for
├── uv.lock               # The exact version of each one
└── requirements.txt      # The same versions, for pip
```

The folders of the blocks have the Python code, and the Rust code is in the `rust/` folder that each of them has inside.

## Render the tutorial

The tutorial has its own R environment, and it reads the files of the Python pipeline, so run that one before. You need R 4.6, its package manager rv, and [Quarto](https://quarto.org/) 1.11 or newer. MageML tells you how to install the first two:

```bash
uv run mage r setup
```

Then render it:

```bash
cd communication && rv sync && cd ..    # installs the R packages
rm -rf docs                             # Quarto doesn't remove the old files of this folder
quarto render communication
```

The diagrams are code too. If you change `communication/diagrams/draw.py`, draw them again:

```bash
uv run --with fonttools --with uharfbuzz python communication/diagrams/draw.py
```

## Notes for contributors

- Commit `pyproject.toml` and `uv.lock` together. The same goes for `rust/Cargo.toml` and `rust/Cargo.lock`, and for `communication/rproject.toml` and `communication/rv.lock`.
- Run the commands with `uv run`, so everyone uses the same environment.
- If you change a block, change its twin in the other language too. `uv run python benchmarks/compare_outputs.py` tells you if both pipelines still store the same rows.

## License

The code has the [MIT license](LICENSE). The fonts and the icons of the diagrams, and the Quarto extension that draws the tabs, keep their own licenses, which are next to them. The data belongs to the State of Iowa, which publishes it in the [Iowa Data Hub](https://data.iowa.gov/catalog/dataset/1051) with the license [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

## Citation

No need to cite, but it would mean a lot if you did! 😃 Feel free to use this code and project structure in your personal or work projects. Make it yours!

## Contact

Have questions, suggestions, or just want to connect? Feel free to reach out!

- LinkedIn: [José Pablo Barrantes](https://www.linkedin.com/in/jose-barrantes/)
- BlueSky: [doggofan77.bsky.social](https://bsky.app/profile/doggofan77.bsky.social)
