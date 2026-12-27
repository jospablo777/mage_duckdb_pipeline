"""
Draws the diagrams of the tutorial, each one for light mode and for dark mode.

    uv run --with fonttools --with uharfbuzz python communication/diagrams/draw.py

The images go to communication/img/diagrams. If you want to change a diagram, change its function
here and run the command again.
"""
from pathlib import Path

from canvas import Canvas

OUTPUT = Path(__file__).parents[1] / "img" / "diagrams"
DIAGRAMS = []


def diagram(name, width, height, title, description):
    """
    Adds a function to the list of diagrams we draw.
    """
    def register(function):
        DIAGRAMS.append((name, width, height, title, description, function))
        return function
    return register


@diagram(
    "lifecycle", 960, 380, "The data lifecycle and where you are",
    "Data goes from the source to the data engineering phase, with ingestion, transformation, "
    "serving, and storage below the three. From there it goes to analytics and predictive "
    "modeling. A red dot next to analytics and predictive modeling says: you're here.",
)
def lifecycle(c):
    c.box(16, 158, 124, 64, "node")
    c.text(78, 197, "Source", 20)
    c.arrow((148, 190), (180, 190))

    c.box(190, 16, 560, 348, "panel", radius=14)
    c.text(470, 54, "Data engineering phase", 20, 600, "on panel")
    for number, (name, color) in enumerate(
        [("Ingestion", "coral"), ("Transformation", "blue"), ("Serving", "lime")]
    ):
        x = 216 + number * 170
        c.box(x, 76, 168, 168, color, radius=8)
        c.text(x + 84, 166, name, 20, 500, "on color")
    for x in (385, 555):
        c.arrow((x - 26, 222), (x + 26, 222), color="on color")
    c.box(216, 262, 508, 74, "slate", radius=8)
    c.text(470, 306, "Storage", 21, 500, "on panel")

    c.arrow((758, 98), (806, 98))
    c.box(816, 62, 128, 72, "node")
    c.text(880, 104, "Analytics", 19)
    c.arrow((758, 282), (806, 282))
    c.box(816, 246, 128, 72, "node")
    c.lines(880, 282, ["Predictive", "modeling"], 19)

    c.circle(784, 190, 8, "red")
    c.arrow((838, 178), (802, 187), color="red", line=4)
    c.lines(884, 176, ["You're", "here"], 18, weight=700, color="red")


def tools(c, done=0, percent=None):
    """
    The lifecycle with the tools of our project. As the tutorial advances, more parts are ready.
    """
    c.box(14, 134, 132, 112, "node")
    c.icon("cloud-down", 80, 170, 44)
    c.lines(80, 217, ["Iowa", "Data Hub"], 16, 1.2, weight=600)
    c.arrow((152, 190), (180, 190))

    c.box(190, 16, 560, 348, "panel", radius=14)
    c.text(488, 55, "Data engineering phase", 20, 600, "on panel")
    c.mageml(350, 48, 26)

    names = [("Ingestion", "coral"), ("Transformation", "blue"), ("Serving", "lime")]
    for number, (name, color) in enumerate(names):
        x = 216 + number * 170
        c.box(x, 80, 168, 164, color, radius=8)
        c.text(x + 12, 103, name, 15, 600, "on color", "start")
    c.logo("python", 266, 160, 50, "on color")
    c.logo("rust", 334, 160, 54, "on color")
    c.logo("polars", 470, 160, 92, "on color")
    c.logo("duckdb", 640, 160, 68, "on color")
    for x in (385, 555):
        c.arrow((x - 26, 224), (x + 26, 224), color="on color")

    c.box(216, 262, 508, 80, "slate", radius=8)
    c.text(228, 284, "Storage", 15, 600, "on panel", "start")
    for x, name in [(346, "raw data"), (490, "between blocks"), (634, "final table")]:
        c.logo("apacheparquet", x, 296, 34, "on panel")
        c.text(x, 331, name, 14, 500, "on panel")

    # What we haven't reached yet stays gray
    analytics = "ink" if percent is None or done >= 5 else "arrow"
    modeling = "ink" if percent is None or done >= 6 else "arrow"
    c.arrow((758, 98), (806, 98))
    c.box(816, 62, 128, 72, "node")
    c.logo("r", 852, 98, 40, analytics)
    c.icon("chart-line", 908, 98, 42, analytics)
    c.arrow((758, 282), (806, 282))
    c.box(816, 246, 128, 72, "node")
    c.logo("python", 852, 282, 36, modeling)
    c.icon("robot", 908, 281, 44, modeling)

    places = [(80, 122), (360, 98), (530, 98), (700, 98), (880, 50), (880, 234)]
    for x, y in places[:done]:
        c.check(x, y)
    if percent is not None:
        c.box(16, 394, 820, 22, "track", radius=11)
        c.box(16, 394, 820 * percent / 100, 22, "blue", radius=11)
        c.text(944, 414, f"{percent}%", 28, 500, "soft", "end")


TOOLS = (
    "Data goes from the Iowa Data Hub to the data engineering phase, orchestrated by MageML: "
    "ingestion with Python and Rust, transformation with Polars, and serving with DuckDB. The raw "
    "data, the results between blocks and the final table are stored as Parquet files. R and "
    "Python consume the data for analytics and predictive modeling."
)


@diagram("tools", 960, 380, "The data lifecycle with the tools of this project", TOOLS)
def tools_plain(c):
    tools(c)


for done, percent, name in [
    (1, 16, "source"), (2, 42, "ingestion"), (3, 60, "transformation"), (4, 82, "serving"),
    (5, 95, "analytics"), (6, 100, "modeling"),
]:
    diagram(
        f"progress-{name}", 960, 430, f"Our progress: {percent}%",
        f"{TOOLS} The first {done} of the six parts are ready.",
    )(lambda c, done=done, percent=percent: tools(c, done, percent))


@diagram(
    "old-api", 960, 250, "The old API got stuck",
    "Six batches of rows in a line. The first four were downloaded. From row 20 million on, the "
    "batches got stuck and nothing else arrived.",
)
def old_api(c):
    c.text(16, 34, "Batches of the Iowa Liquor Sales data", 18, 600, align="start")
    names = ["Batch 1", "Batch 2", "Batch 3", "Batch ...", "Stuck batch", "Stuck batch"]
    for number, name in enumerate(names):
        x = 16 + number * 157
        ready = number < 4
        c.box(x, 72, 143, 84, "lime soft" if ready else "coral soft", radius=10)
        c.text(x + 71, 120, name, 18, 600)
        if ready:
            c.check(x + 71, 186, 28)
            c.arrow((x + 118, 62), (x + 118, 48), (x + 176, 48), (x + 176, 62), line=2.5)
        else:
            c.circle(x + 71, 186, 14, "red")
            c.icon("x", x + 71, 186, 20, "white", line=3)
    c.arrow((637, 222), (637, 60), color="red", head=False, line=2, dash="5 6")
    c.text(649, 232, "around row 20 million", 16, 600, "red", "start")


@diagram(
    "hub", 960, 400, "The Iowa Data Hub has one data set per year",
    "On the left, one big file with the sales from 2012 to 2026: 35.5 million rows in 7 GB. On "
    "the right, fifteen smaller files, one per year. Only 2026 grows, so we download that one.",
)
def hub(c):
    c.box(16, 16, 268, 368, "card", radius=14)
    c.text(150, 50, "Everything in one file", 18, 600)
    c.icon("file-zip", 150, 150, 120, "soft", line=1.1)
    c.text(150, 252, "2012 to 2026", 19, 600)
    c.text(150, 280, "35.5 million rows", 16, 400, "soft")
    c.text(150, 302, "7 GB", 16, 400, "soft")
    c.lines(150, 350, ["One new month, and you", "download it all again"], 15, weight=500)

    c.box(312, 16, 632, 368, "blue soft", radius=14)
    c.text(628, 50, "One file per year", 18, 600)
    rows = [2.1, 2.1, 2.1, 2.2, 2.3, 2.3, 2.4, 2.4, 2.6, 2.6, 2.6, 2.6, 2.6, 2.5, 2.2]
    for number, millions in enumerate(rows):
        x, y = 334 + number % 5 * 119, 72 + number // 5 * 90
        year = 2012 + number
        last = year == 2026
        c.box(x, y, 109, 78, "coral" if last else "white", radius=8)
        ink = "on color" if last else "ink"
        c.icon("file-zip", x + 26, y + 39, 32, ink, line=1.4)
        c.text(x + 74, y + 37, str(year), 18, 600, ink)
        c.text(x + 74, y + 58, f"{millions} M", 14.5, 500, "on color" if last else "soft")
    c.text(628, 368, "Iowa closed the years 2012 to 2025. Each month, only 2026 grows.", 15.5)


BLOCKS = {
    "Data loader": ("#4877FF", "white", "download"),
    "Custom": ("#00A9C0", "white", "box"),
    "Transformer": ("#7D55EC", "white", "transform"),
    "Data exporter": ("#FFCC19", "#172243", "upload"),
}


def block(c, x, y, width, name, kind):
    """
    A block with the colors it has in the editor of MageML.
    """
    color, ink, icon = BLOCKS[kind]
    c.box(x, y, width, 54, "white", radius=8, stroke=color)
    c.box(x + 9, y + 9, 36, 36, color, radius=6)
    c.icon(icon, x + 27, y + 27, 24, ink, line=1.8)
    c.text(x + 55, y + 24, name, 13.5, 600, "ink", "start", "code")
    c.text(x + 55, y + 42, kind, 13, 500, "soft", "start")


@diagram(
    "dag", 960, 456, "The blocks of our pipeline",
    "Three blocks start: get_schema_from_metadata, soda_records_per_year and check_local_db. The "
    "three feed pull_data_from_socrata. After it, one after the other: product_transformations, "
    "sales_and_price_related_metrics, volume_based_features, time_based_features, "
    "enforce_table_schema and export_polars_to_parquet.",
)
def dag(c):
    starts = [
        ("get_schema_from_metadata", "Data loader"), ("soda_records_per_year", "Data loader"),
        ("check_local_db", "Custom"),
    ]
    for number, (name, kind) in enumerate(starts):
        y = 111 + number * 90
        if number != 1:
            c.arrow((280, y + 27), (305, y + 27), (305, 228), (326, 228), head=False)
        block(c, 10, y, 270, name, kind)
    c.arrow((280, 228), (326, 228))
    block(c, 334, 201, 246, "pull_data_from_socrata", "Data loader")
    c.arrow((580, 228), (597, 228), (597, 37), (612, 37), corner=8)
    chain = [
        ("product_transformations", "Transformer"),
        ("sales_and_price_related_metrics", "Transformer"),
        ("volume_based_features", "Transformer"),
        ("time_based_features", "Transformer"),
        ("enforce_table_schema", "Transformer"),
        ("export_polars_to_parquet", "Data exporter"),
    ]
    for number, (name, kind) in enumerate(chain):
        y = 10 + number * 76
        block(c, 620, y, 330, name, kind)
        if number:
            c.arrow((785, y - 20), (785, y - 4), line=2.5)


@diagram(
    "block", 960, 290, "How a MageML block works",
    "The API sends data to block 1, which runs its main task, stores the result and tests it. If the "
    "tests pass, block 2 reads the result and continues.",
)
def mage_block(c):
    c.box(10, 92, 112, 96, "node")
    c.icon("cloud", 66, 128, 48)
    c.text(66, 172, "API", 17, 600)
    c.arrow((130, 140), (162, 140))

    c.box(172, 16, 522, 258, "stage", radius=14)
    c.text(433, 254, "MageML block 1", 18, 600, "on stage")
    parts = [("Main task", "settings"), ("Storage", None), ("Tests", "test-pipe")]
    for number, (name, icon) in enumerate(parts):
        x = 192 + number * 170
        c.box(x, 50, 142, 172, "white", radius=10)
        c.text(x + 71, 86, name, 18, 600)
        if icon:
            c.icon(icon, x + 71, 150, 76, "ink", line=1.3)
        else:
            c.logo("apacheparquet", x + 71, 150, 64)
        if number:
            c.arrow((x - 23, 136), (x - 5, 136), color="on stage")

    c.arrow((702, 140), (734, 140))
    c.box(744, 16, 206, 258, "stage", radius=14)
    c.text(847, 254, "MageML block 2", 18, 600, "on stage")
    c.box(764, 50, 166, 172, "white", radius=10)
    c.text(847, 86, "Main task", 18, 600)
    c.icon("settings", 847, 150, 76, "ink", line=1.3)


@diagram(
    "download", 960, 460, "How we download the years",
    "The function load_data_from_api uses a ThreadPoolExecutor with three workers. Each worker "
    "asks the Iowa Data Hub for a year. When a year arrives, the workers take turns to convert it "
    "from CSV to Parquet, and the file lands in data/raw. The library rich shows the progress.",
)
def download(c):
    c.box(286, 10, 220, 70, "node")
    c.icon("cloud-down", 326, 45, 46)
    c.text(422, 51, "Iowa Data Hub", 18, 600)
    c.arrow((340, 130), (340, 90))
    c.arrow((452, 88), (452, 128))

    c.box(10, 138, 940, 312, "stage", radius=14)
    c.text(32, 171, "load_data_from_api()", 17, 600, "on stage", "start", "code")

    c.box(30, 194, 212, 236, "white", radius=10)
    c.text(136, 228, "ThreadPoolExecutor", 15, 600, family="code")
    c.icon("needle-thread", 136, 302, 96, "royal", line=1.3)
    c.lines(136, 390, ["Three downloads", "at a time"], 16)

    for number, year in enumerate((2012, 2013, 2014)):
        y = 194 + number * 83
        c.box(290, y, 158, 70, "white", radius=10)
        c.icon("truck-delivery", 326, y + 35, 42, "ink", line=1.5)
        c.text(398, y + 31, "Worker", 16, 600)
        c.text(398, y + 53, str(year), 15, 500, "soft")
        c.arrow((242, 312), (264, 312), (264, y + 35), (282, y + 35), color="on stage", corner=8)
        c.arrow(
            (448, y + 35), (468, y + 35), (468, 312), (488, 312), color="on stage", corner=8,
            head=number == 1,
        )

    c.box(498, 194, 200, 236, "yellow", radius=10)
    c.lines(598, 234, ["One conversion", "at a time"], 17, weight=600, color="#172243")
    c.icon("lock", 598, 312, 78, "#172243", line=1.4)
    c.text(598, 400, "CSV to Parquet", 16, 500, "#172243")
    c.arrow((702, 312), (728, 312), color="on stage")

    c.box(738, 194, 192, 236, "lime", radius=10)
    c.text(834, 232, "Landing zone", 17, 600, "on color")
    c.icon("plane-arrival", 834, 306, 84, "on color", line=1.4)
    c.text(834, 390, "data/raw", 16, 600, "on color", family="code")
    c.text(834, 412, "a file per year", 15, 500, "on color")

    c.box(566, 10, 384, 70, "cream", radius=10)
    c.icon("telescope", 602, 46, 46, "ink", line=1.4)
    c.text(636, 38, "rich watches the rows arrive", 16, 600, align="start")
    c.box(636, 52, 240, 9, "track", radius=4)
    c.box(636, 52, 108, 9, "coral", radius=4)
    c.text(936, 62, "45%", 15, 600, align="end")


@diagram(
    "resume", 960, 366, "How the pipeline decides what to download",
    "A table with four cases. If the API and the local table have the same number of rows, there "
    "is nothing to do. If the numbers are different, the year is downloaded again. If the raw "
    "file of the year already landed, it isn't downloaded again. If there is nothing, the year is "
    "downloaded.",
)
def resume(c):
    columns = [(30, "Year"), (150, "Rows in the API"), (340, "Rows in our table"), (536, "What we do")]
    for x, name in columns:
        c.text(x, 30, name, 16, 600, "soft", "start")
    cases = [
        ("2023", "2,639,557", "2,639,557", "lime soft", "circle-check", "green",
         "The numbers are the same", "Nothing to do"),
        ("2026", "2,243,625", "2,029,764", "blue soft", "refresh", "royal",
         "Iowa published a new month", "We download the year again"),
        ("2024", "2,590,975", "0", "cream", "plane-arrival", "ink",
         "Its raw file landed in an earlier run", "We continue without downloading"),
        ("2025", "2,490,620", "0", "coral soft", "cloud-down", "coral",
         "We have nothing", "We download it"),
    ]
    for number, (year, remote, local, fill, icon, color, why, what) in enumerate(cases):
        y = 46 + number * 79
        c.box(10, y, 940, 70, fill, radius=10)
        c.text(30, y + 43, year, 21, 700, align="start")
        c.text(150, y + 42, remote, 18, 500, align="start", family="code")
        c.text(340, y + 42, local, 18, 500, align="start", family="code")
        c.icon(icon, 558, y + 35, 38, color, line=1.8)
        c.text(592, y + 31, what, 17, 600, align="start")
        c.text(592, y + 53, why, 15, 400, "soft", align="start")


@diagram(
    "partitions", 960, 430, "One file per month",
    "On the left, the folders of the table: year=2025, year=2026, and inside of them a folder per "
    "month with a data.parquet file. On the right, a grid with the 179 months from January 2012 "
    "to November 2026. A query that asks for November 2026 opens only that file.",
)
def partitions(c):
    c.box(10, 10, 400, 410, "card", radius=14)
    tree = [
        (0, "folder", "data/iowa_liquor_sales"), (1, "folder", "year=2012"), (1, None, "..."),
        (1, "folder-open", "year=2026"), (2, "folder", "month=1"), (2, None, "..."),
        (2, "folder-open", "month=11"), (3, "table", "data.parquet"),
    ]
    for number, (level, icon, name) in enumerate(tree):
        x, y = 38 + level * 34, 50 + number * 48
        last = number == len(tree) - 1
        if last:
            c.box(x - 16, y - 21, 214, 42, "coral", radius=8)
        if icon:
            c.icon(icon, x, y, 27, "on color" if last else "ink", line=1.6)
        c.text(
            x + (24 if icon else 0), y + 6, name, 16.5, 600 if last else 500,
            "on color" if last else "ink", "start", "code",
        )

    c.box(432, 10, 518, 66, "code", radius=10)
    c.text(452, 36, "SELECT * FROM iowa_liquor_sales", 15.5, 500, "ink", "start", "code")
    c.text(452, 60, "WHERE year = 2026 AND month = 11", 15.5, 700, "ink", "start", "code")
    for month, letter in enumerate("JFMAMJJASOND"):
        c.text(521 + month * 37, 100, letter, 14, 600, "soft")
    for row in range(15):
        y = 110 + row * 18.6
        c.text(490, y + 12.5, str(2012 + row), 13.5, 500, "soft", "end")
        for month in range(12):
            if (row, month) == (14, 11):
                continue
            asked = (row, month) == (14, 10)
            c.box(504 + month * 37, y, 33, 14.6, "coral" if asked else "node", radius=3)
    c.text(948, 415, "DuckDB opens 1 of the 179 files", 17, 600, align="end")


@diagram(
    "replace", 960, 246, "How we replace a file",
    "First we write the new month to data.tmp while everybody reads the old data.parquet. Then we "
    "give the new file its final name, in one step. After that, everybody reads the new "
    "data.parquet.",
)
def replace(c):
    steps = [
        ("1. We write with another name", "Queries read the old file"),
        ("2. We give it the final name", "It is a single step for the disk"),
        ("3. The new month is ready", "Queries read the new file"),
    ]
    for number, (title, note) in enumerate(steps):
        x = 10 + number * 322
        c.box(x, 10, 296, 226, "card", radius=14)
        c.text(x + 148, 42, title, 17, 600)
        c.text(x + 148, 218, note, 15.5, 500, "soft")
        if number:
            c.arrow((x - 23, 122), (x - 5, 122))

    def file(x, y, name, fill, ink="on color"):
        c.box(x - 58, y - 52, 116, 104, fill, radius=10)
        c.logo("apacheparquet", x, y - 12, 46, ink)
        c.text(x, y + 38, name, 13.5, 600, ink, family="code")

    file(84, 126, "data.parquet", "lime")
    file(232, 126, "data.tmp", "yellow", "#172243")
    file(406, 126, "data.tmp", "yellow", "#172243")
    file(554, 126, "data.parquet", "node", "soft")
    c.arrow((468, 126), (490, 126))
    c.icon("x", 554, 118, 84, "red", line=2)
    file(802, 126, "data.parquet", "lime")
    c.check(860, 76, 28)


@diagram(
    "lazy", 960, 440, "A DataFrame and a LazyFrame",
    "With DataFrames, each of the four blocks holds all the rows in RAM. With LazyFrames, the "
    "blocks pass a plan to each other, and the rows go from one Parquet file to another in small "
    "batches.",
)
def lazy(c):
    names = ["product", "price", "volume", "time"]

    c.text(16, 32, "With a DataFrame, all the rows are in RAM", 18, 600, align="start")
    for number, name in enumerate(names):
        x = 16 + number * 238
        c.box(x, 50, 214, 138, "coral soft", radius=10)
        c.text(x + 14, 76, name, 15, 600, align="start", family="code")
        for row in range(5):
            for column in range(14):
                c.box(x + 14 + column * 13.4, 90 + row * 17, 10.4, 13, "coral", radius=2)
        if number:
            c.arrow((x - 21, 119), (x - 4, 119), line=2.5)

    c.text(16, 248, "With a LazyFrame, the rows pass in small batches", 18, 600, align="start")
    c.box(150, 268, 660, 156, "blue soft", radius=10)
    for number, name in enumerate(names):
        x = 170 + number * 158
        c.box(x, 286, 146, 40, "white", radius=8)
        c.icon("list-check", x + 20, 306, 22, "ink", line=1.8)
        c.text(x + 38, 311, f"+ {name}", 15, 600, align="start", family="code")
        if number:
            c.arrow((x - 10, 306), (x - 3, 306), line=2, head=False)
    c.logo("apacheparquet", 76, 372, 72, "ink")
    c.logo("apacheparquet", 886, 372, 72, "ink")
    c.arrow((124, 372), (838, 372), line=2.5, dash="2 9")
    for batch in (212, 372, 532, 692):
        c.box(batch - 26, 350, 60, 44, "blue soft", radius=0)
        for row in range(2):
            for column in range(4):
                c.box(batch - 21 + column * 13.4, 355 + row * 17, 10.4, 13, "blue", radius=2)
    c.text(480, 414, "the plan runs when a block writes a file", 14.5, 500, "soft")


@diagram(
    "chain", 960, 400, "Seven programs or a compiled chain",
    "Above, seven Rust blocks as seven programs. Each one writes its result to a file and the "
    "next one reads it: 49 seconds, 22.7 GB of RAM and 52 GB written to disk. Below, the same "
    "seven blocks compiled into one program with a single plan: 7.4 seconds, 0.8 GB of RAM and "
    "4.9 GB written to disk.",
)
def chain(c):
    names = ["pull", "product", "price", "volume", "time", "schema", "export"]

    def numbers(y, time, memory, disk, color):
        c.box(750, y, 200, 134, color, radius=10)
        c.text(850, y + 46, time, 30, 700)
        c.text(850, y + 82, f"{memory} of RAM", 16.5, 600)
        c.text(850, y + 110, f"{disk} written to disk", 15, 500, "soft")

    c.text(10, 34, "One program per block", 18, 600, align="start")
    for number, name in enumerate(names):
        x = 10 + number * 104
        c.box(x, 74, 76, 86, "slate", radius=8)
        c.text(x + 38, 106, name, 14, 600, "on panel", family="code")
        c.logo("rust", x + 38, 134, 28, "on panel")
        if number:
            c.icon("file-text", x - 14, 117, 27, "coral", line=2)
    numbers(50, "49 s", "22.7 GB", "52 GB", "coral soft")

    c.text(10, 236, "One compiled program, with one plan", 18, 600, align="start")
    c.box(10, 256, 700, 104, "stage", radius=12)
    for number, name in enumerate(names):
        x = 24 + number * 97
        c.box(x, 278, 84, 60, "white", radius=8)
        c.text(x + 42, 313, name, 14, 600, family="code")
        if number:
            c.arrow((x - 11, 308), (x - 2, 308), color="on stage", line=2.5, head=False)
    numbers(242, "7.4 s", "0.8 GB", "4.9 GB", "lime soft")


@diagram(
    "terminal", 960, 404, "The pipeline in the terminal",
    "A terminal four minutes after the start of the pipeline. Four years have landed, and three "
    "more are downloading, each with its progress bar. Another bar adds up all the years: 34 "
    "percent, 12 of 35.5 million rows, 7 minutes left.",
)
def terminal(c):
    c.box(2, 2, 956, 400, "screen", radius=12, stroke="screen edge")
    for x, color in [(28, "#FF6F61"), (50, "#FFD966"), (72, "#A8D44C")]:
        c.circle(x, 26, 7, color)
    c.text(480, 31, "uv run mage run . socrata_iowa_liquor_pipeline", 14, 500, "screen soft", family="code")

    column = 8.4  # the width of a letter of our code font with size 14

    def write(row, *pieces):
        x = 24
        for text, color, weight in pieces:
            c.text(x, 72 + row * 24, text, 14, weight, color, "start", "code")
            x += column * len(text)

    def message(row, number, block, text):
        write(
            row, (f"{number}/10 ", "screen cyan", 700), (f"{block}  ", "screen text", 700),
            (text, "screen text", 400),
        )

    message(0, 3, "check_local_db", "There is no local data yet, so this is our first load.")
    message(1, 1, "get_schema_from_metadata", "The data set has 23 columns.")
    message(2, 2, "soda_records_per_year", "The API has 35,501,592 rows in 15 years.")
    message(3, 4, "pull_data_from_socrata", "Years to be fetched: 2012, 2013, 2014, 2015, 2016, 2017,")
    write(4, ("2018, 2019, 2020, 2021, 2022, 2023, 2024, 2025, 2026.", "screen text", 400))
    landed = ["2012: 2,082,059", "2014: 2,097,796", "2016: 2,279,893", "2017: 2,291,276"]
    for number, year in enumerate(landed):
        write(5 + number, (f"{year} rows landed.", "screen text", 400))

    bars = [
        ("All the years   ", 34, "12.0 of 35.5 million rows", "0:07:10"),
        ("2013 downloading", 21, " 0.4 of 2.1 million rows", "1:30:20"),
        ("2015 downloading", 37, " 0.8 of 2.2 million rows", "0:05:59"),
        ("2018 downloading", 86, " 2.0 of 2.4 million rows", "0:00:07"),
    ]
    for number, (name, percent, rows, left) in enumerate(bars):
        row = 9.6 + number
        y = 72 + row * 24
        write(row, (name, "screen text", 700 if number == 0 else 400))
        c.box(176, y - 8, 400, 6, "screen track", radius=3)
        c.box(176, y - 8, 4 * percent, 6, "screen bar", radius=3)
        c.text(626, y, f"{percent}%", 14, 500, "screen text", "end", "code")
        c.text(852, y, rows, 14, 400, "screen text", "end", "code")
        c.text(936, y, left, 14, 500, "screen cyan", "end", "code")


def main():
    OUTPUT.mkdir(parents=True, exist_ok=True)
    for name, width, height, title, description, draw in DIAGRAMS:
        for mode in ("light", "dark"):
            canvas = Canvas(width, height, title, description, dark=mode == "dark")
            draw(canvas)
            canvas.save(OUTPUT / f"{name}-{mode}.svg")
    print(f"{len(DIAGRAMS)} diagrams in {OUTPUT}")


if __name__ == "__main__":
    main()
