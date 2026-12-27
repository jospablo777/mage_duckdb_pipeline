"""
What you see in the terminal while the pipeline runs.
"""
import yaml
from pathlib import Path
from rich.console import Console
from rich.progress import BarColumn, Progress, SpinnerColumn, TimeRemainingColumn

# soft_wrap keeps each message in one line, also in the logs of a trigger
console = Console(soft_wrap=True, highlight=False)


def report(message, **kwargs):
    """
    Prints a message with the place of the block in the pipeline, so you know how far you are:

    4/10 pull_data_from_socrata  Years to be fetched: 2025, 2026.

    MageML gives each block its own name and the name of its pipeline in kwargs. With them we
    look for the block in the metadata.yaml of the pipeline, which lists all the blocks in order.

    Args:
        message (str): what you want to tell.
        kwargs (dict): the kwargs of your block, as they come.
    """
    metadata = Path(kwargs["repo_path"], "pipelines", kwargs["pipeline_uuid"], "metadata.yaml")
    blocks = [block["uuid"] for block in yaml.safe_load(metadata.read_text())["blocks"]]
    block = kwargs["block_uuid"]
    console.print(f"[bold cyan]{blocks.index(block) + 1}/{len(blocks)}[/] [bold]{block}[/]  {message}")


def rows_bars():
    """
    Progress bars that count millions of rows and estimate the time left:

    2025 downloading ━━━━━━━━━━━━━━━━━━━━━━  56%  1.4 of 2.5 million rows  0:00:21

    Returns:
        rich.progress.Progress: use it in a with statement, and add one task for each bar.
    """
    return Progress(
        SpinnerColumn(),
        "{task.description}",
        BarColumn(),
        "{task.percentage:>3.0f}%",
        "{task.completed:.1f} of {task.total:.1f} million rows",
        TimeRemainingColumn(),
        console=console,
    )
