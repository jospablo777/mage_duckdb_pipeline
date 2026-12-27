"""
Runs the pipelines one after the other, and writes down what each of them used.

    uv run python benchmarks/run.py                          # five years, three runs of each
    uv run python benchmarks/run.py --years 15 python rust   # all the years, only the new ones

Before you start, close the programs you don't need, and keep around 40 GB of free disk. We work
with copies of the project in benchmarks/work, so your data stays as it is.
"""
import argparse
import csv
import os
import re
import shutil
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

import duckdb

import mirror
from measure import measure

HERE = Path(__file__).parent
PROJECT = HERE.parent
WORK = HERE / "work"
RESULTS = HERE / "results"

# The last commit with the original pipeline, the one that stored the sales in a DuckDB file
ORIGINAL_COMMIT = "30ef058"

PIPELINE = "socrata_iowa_liquor_pipeline"
DATABASE = "data/iowa_liquor.duckdb"

# What we compare: the folder of the copy, the pipeline, where it stores the sales, and the
# environment variables we add
CONTENDERS = {
    # The original pipeline, with mage-ai 0.9.75 and Polars 0.19. We only changed how it reads the
    # API, because the old API doesn't exist any more.
    "old": ("old", PIPELINE, DATABASE, {}),
    # The original blocks on MageML and Polars 2. The difference with "old" is what you get if you
    # change the platform and keep your code.
    "old_on_mageml": ("old_on_mageml", PIPELINE, DATABASE, {}),
    "python": ("new", PIPELINE, "data/iowa_liquor_sales", {}),
    "rust": ("new", f"{PIPELINE}_rust", "data/iowa_liquor_sales_rust", {}),
    # MageML compiles seven of our Rust blocks into one program. Here we ask it for one program
    # per block, to see how much we gain with the compiled chain.
    "rust_without_chain": (
        "new", f"{PIPELINE}_rust", "data/iowa_liquor_sales_rust", {"MAGE_COMPILED_CHAINS": "off"},
    ),
}


def prepare(folder):
    """
    Makes the copy of the project a contender works in, and returns its mage command.
    """
    copy = WORK / folder
    if folder == "new":
        skip = shutil.ignore_patterns(
            ".*", "benchmarks", "communication", "data", "do_not_commit", "docs"
        )
        shutil.copytree(PROJECT, copy, ignore=skip, dirs_exist_ok=True)
        mage = Path(sys.executable).with_name("mage")
        # Compiling is not part of the race. The first time, it takes a couple of minutes.
        subprocess.run([mage, "rust", "build", "."], cwd=copy, check=True)
        return mage

    if not copy.exists():
        copy.mkdir(parents=True)
        code = subprocess.run(
            ["git", "archive", ORIGINAL_COMMIT], cwd=PROJECT, check=True, capture_output=True
        ).stdout
        subprocess.run(["tar", "-x"], cwd=copy, input=code, check=True)
        for patch in ["old.patch"] if folder == "old" else ["old.patch", "old_on_mageml.patch"]:
            subprocess.run(["patch", "-p1", "-i", HERE / "patches" / patch], cwd=copy, check=True)
    if folder == "old":
        subprocess.run(["uv", "sync", "--frozen"], cwd=copy, check=True)
        return copy / ".venv" / "bin" / "mage"
    return Path(sys.executable).with_name("mage")


def set_variables(metadata, **variables):
    """
    Changes the variables of a pipeline in its metadata.yaml. The original pipeline had no
    YEARS_PER_RUN. It always took five.
    """
    text = metadata.read_text()
    for name, value in variables.items():
        text = re.sub(rf"(?m)^  {name}: .*$", f"  {name}: {value}", text)
    metadata.write_text(text)


def table_size(table):
    """
    Counts the rows a pipeline stored, and the MB they use on disk.
    """
    if table.suffix == ".duckdb":
        with duckdb.connect(table, read_only=True) as connection:
            rows = connection.sql("SELECT count(*) FROM iowa_liquor_sales").fetchall()[0][0]
        return rows, table.stat().st_size / 1e6
    files = list(table.glob("*/*/*.parquet"))
    rows = duckdb.sql(f"SELECT count(*) FROM '{table}/*/*/*.parquet'").fetchall()[0][0]
    return rows, sum(file.stat().st_size for file in files) / 1e6


def fill_disk_cache():
    """
    Reads the files of the mirror, so they are in RAM when a pipeline asks for them. A pipeline that
    needs a lot of RAM pushes them out, and without this the next one would wait for the disk.
    """
    for file in mirror.served:
        with file.open("rb") as content:
            while content.read(16 * 1024 * 1024):
                pass


def run(name, mage, years):
    """
    Runs a pipeline that starts without any data, and measures it.
    """
    fill_disk_cache()
    folder, pipeline, table, variables = CONTENDERS[name]
    copy = WORK / folder
    shutil.rmtree(copy / "data", ignore_errors=True)
    (copy / "data").mkdir()
    set_variables(
        copy / "pipelines" / pipeline / "metadata.yaml",
        DOMAIN=mirror.ADDRESS, YEARS_PER_RUN=years,
    )
    result = measure(
        [mage, "run", ".", pipeline],
        cwd=copy,
        env={
            **os.environ,
            **variables,
            "MAGE_DATA_DIR": str(WORK / f"{folder}_mage"),
            "PYTHONUNBUFFERED": "1",  # so we know when each message was printed
            "REQUESTS_CA_BUNDLE": str(mirror.CERTIFICATE),
            "SSL_CERT_FILE": str(mirror.CERTIFICATE),
        },
    )
    if result["exit_code"] != 0:
        print("\n".join(text for _, text in result["lines"][-40:]))
        sys.exit(f"{name} failed")
    result["rows"], result["table_mb"] = table_size(copy / table)
    return result


def save(file, header, rows):
    """
    Adds rows to one of our CSV files, and writes the header if the file is new.
    """
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / file
    is_new = not path.exists()
    with path.open("a", newline="") as output:
        writer = csv.writer(output, lineterminator="\n")
        if is_new:
            writer.writerow(header)
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description="Compares the pipelines.")
    parser.add_argument("contenders", nargs="*", default=list(CONTENDERS))
    parser.add_argument("--years", type=int, default=5)
    parser.add_argument("--repeat", type=int, default=3)
    options = parser.parse_args()

    threading.Thread(target=mirror.create_server().serve_forever, daemon=True).start()
    commands = {name: prepare(CONTENDERS[name][0]) for name in options.contenders}

    # The first run downloads the files to the mirror, and MageML compiles the chain of Rust blocks. It
    # would be unfair to count it, so we run every pipeline once before we measure.
    for name in options.contenders:
        print(f"{name}: first run, without measuring")
        run(name, commands[name], options.years)

    results = {name: [] for name in options.contenders}
    for number in range(1, options.repeat + 1):
        # We take turns. If something slows down the computer for a while, it affects everybody.
        for name in options.contenders:
            time.sleep(5)
            result = run(name, commands[name], options.years)
            results[name].append(result)
            print(
                f"{name}, run {number}: {result['seconds']} s, {result['cpu_seconds']} CPU s, "
                f"{result['peak_memory_mb']:,} MB of RAM, {result['rows']:,} rows"
            )

    measures = [
        "seconds", "cpu_seconds", "cores", "peak_memory_mb", "disk_written_mb", "rows", "table_mb",
    ]
    for name, runs in results.items():
        save(
            "runs.csv",
            ["pipeline", "years", "run", *measures],
            [
                [name, options.years, number, *(round(result[measure], 1) for measure in measures)]
                for number, result in enumerate(runs, 1)
            ],
        )
        # We draw the memory of the run in the middle, the one with the median time
        middle = statistics.median_low(result["seconds"] for result in runs)
        typical = next(result for result in runs if result["seconds"] == middle)
        save(
            "memory.csv",
            ["pipeline", "years", "second", "memory_mb"],
            [[name, options.years, second, round(memory / 1e6)] for second, memory in typical["samples"]],
        )
        save(
            "messages.csv",
            ["pipeline", "years", "second", "message"],
            [[name, options.years, second, text] for second, text in typical["lines"] if text.strip()],
        )


if __name__ == "__main__":
    main()
