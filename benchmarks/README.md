# What we gained

This folder has the benchmark of the [tutorial](https://jospablo777.github.io/mage_duckdb_pipeline/data_pipeline_mage.html). We compare the original pipeline of this project (mage-ai 0.9.75, Polars 0.19 and a DuckDB file) with the new ones (MageML 0.9.9 and a Parquet file per month), in Python and in Rust.

## Results

Five years of sales, 2012 to 2016, with 10,707,994 rows. Each number is the median of three runs.

| Pipeline | Time | CPU time | Peak of RAM | Written to disk | Final table |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original | 79.1 s | 119.5 s | 36.1 GB | 2.8 GB | 952 MB |
| Original code on MageML | 20.7 s | 84.6 s | 21.0 GB | 2.1 GB | 911 MB |
| New, in Python | 7.5 s | 45.9 s | 1.1 GB | 6.3 GB | 269 MB |
| New, in Rust | 7.4 s | 36.9 s | 0.8 GB | 4.9 GB | 266 MB |
| New, in Rust, one program per block | 49.2 s | 226.2 s | 22.7 GB | 52.1 GB | 266 MB |

All the years, 2012 to November 2026, with 35,501,592 rows:

| Pipeline | Time | CPU time | Peak of RAM | Written to disk | Final table |
| --- | ---: | ---: | ---: | ---: | ---: |
| New, in Python | 21.8 s | 161.7 s | 1.4 GB | 21.3 GB | 918 MB |
| New, in Rust | 28.1 s | 176.1 s | 0.8 GB | 16.4 GB | 901 MB |

The original pipeline is not in the second table because it can't load all the years. Its table has the invoice id as the primary key, and since September 2025 the API repeats it.

Some things to keep in mind when you read the numbers:

- The RAM is the memory of all the processes of a pipeline together. The computer has 24 GB, so the original pipeline didn't fit, and macOS had to compress part of its memory and send another part to the disk. That is one of the reasons it takes longer.
- The download is not here. A small server in the same computer sends the files, because the speed of your connection changes every day. With the real API and around 90 Mbps, the first load takes 12 minutes, and 11 of them are the download.
- We measured in December 2026 on an Apple M4 Pro with 14 cores, 24 GB of RAM and macOS 26.6, with other programs open. Your numbers will be different, and the order should be the same.

## Repeat it

You need [uv](https://docs.astral.sh/uv/), [Rust](https://rustup.rs/), 40 GB of free disk and some patience. The first time, `run.py` downloads the files from Iowa and installs the original pipeline with its old packages. It works with copies of the project in `benchmarks/work`, so your data stays as it is.

```bash
uv run python benchmarks/run.py                          # five years, all the pipelines
uv run python benchmarks/run.py --years 15 python rust   # all the years, the new pipelines
```

There are three smaller experiments. They need the data, so run the pipelines before.

```bash
uv run python benchmarks/read_ahead.py        # RAM of Polars, depending on how far ahead it reads
uv run python benchmarks/layouts.py           # speed of DuckDB with four ways to store the sales
uv run python benchmarks/compare_outputs.py   # checks that Python and Rust store the same rows
```

You can also measure any other command:

```bash
uv run python benchmarks/measure.py run.json -- uv run mage run . socrata_iowa_liquor_pipeline
```

When you finish, delete `benchmarks/work`.

## Files

| File | What it has |
| --- | --- |
| `run.py` | Runs the pipelines by turns and writes the results |
| `measure.py` | Measures the time, the CPU, the RAM and the disk of a command and its processes |
| `mirror.py` | A copy of the Iowa Data Hub in your computer |
| `patches/` | The changes the original pipeline needs to read the new API, and to run on MageML |
| `results/runs.csv` | A row for each run |
| `results/memory.csv` | The RAM every 50 ms, for the run with the median time |
| `results/messages.csv` | What that run printed, and when |
| `results/first_load.csv` | When each year started, finished its download and landed, in seconds, in a first load with the real API |
| `results/read_ahead.csv` | What `read_ahead.py` measured |
| `results/layouts.csv` | What `layouts.py` measured |
