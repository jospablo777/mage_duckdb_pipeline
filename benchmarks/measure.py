"""
Runs a command and tells you how much time, CPU, RAM and disk it used.

    uv run python benchmarks/measure.py run.json -- uv run mage run . my_pipeline

Mage starts other processes to run the blocks, and the RAM of a pipeline is the RAM of all of them.
So, every 50 ms, we add up the memory of the command and of every process that comes from it.

- On macOS we read the physical footprint, the number you see in the Activity Monitor.
- On Linux we read the PSS (proportional set size). When several processes share a piece of
  memory, the PSS counts it once.
"""
import ctypes
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import psutil

INTERVAL = 0.05  # seconds between two looks at the memory


class RUsageInfo(ctypes.Structure):
    """What macOS tells us about a process: the struct rusage_info_v4 of sys/resource.h."""

    _fields_ = [("uuid", ctypes.c_uint8 * 16)] + [
        (name, ctypes.c_uint64)
        for name in (
            "user_time", "system_time", "pkg_idle_wkups", "interrupt_wkups", "pageins",
            "wired_size", "resident_size", "phys_footprint", "proc_start_abstime",
            "proc_exit_abstime", "child_user_time", "child_system_time",
            "child_pkg_idle_wkups", "child_interrupt_wkups", "child_pageins",
            "child_elapsed_abstime", "diskio_bytesread", "diskio_byteswritten",
            "cpu_time_qos_default", "cpu_time_qos_maintenance", "cpu_time_qos_background",
            "cpu_time_qos_utility", "cpu_time_qos_legacy", "cpu_time_qos_user_initiated",
            "cpu_time_qos_user_interactive", "billed_system_time", "serviced_system_time",
            "logical_writes", "lifetime_max_phys_footprint", "instructions", "cycles",
            "billed_energy", "serviced_energy", "interval_max_phys_footprint", "runnable_time",
        )
    ]


def usage_macos(process):
    info = RUsageInfo()
    if LIBPROC.proc_pid_rusage(process.pid, 4, ctypes.byref(info)) != 0:
        raise psutil.NoSuchProcess(process.pid)
    # A process that is about to end can report -1 bytes, and this structure shows a -1 as a huge
    # number. We take it as zero.
    written = info.diskio_byteswritten
    return info.phys_footprint, 0 if written >= 2**63 else written


def usage_linux(process):
    return process.memory_full_info().pss, process.io_counters().write_bytes


if sys.platform == "darwin":
    LIBPROC = ctypes.CDLL("/usr/lib/libproc.dylib")
    usage = usage_macos
else:
    usage = usage_linux


def measure(command, **options):
    """
    Runs the command until it ends and returns its measurements.

    The options go to subprocess.Popen, in case you want to run the command in another folder (cwd)
    or with other environment variables (env).
    """
    samples = []  # (seconds since the start, bytes of RAM)
    written = {}  # process id: bytes it has written to disk
    lines = []    # (seconds since the start, what the command printed)

    start = time.perf_counter()
    child = subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace",
        **options,
    )

    # With the time of each message we can tell which block was running at any moment
    def listen():
        for line in child.stdout:
            lines.append((round(time.perf_counter() - start, 2), line.rstrip()))

    listener = threading.Thread(target=listen)
    listener.start()

    root = psutil.Process(child.pid)
    while True:
        # wait4() tells us if the command has ended, and gives us the CPU time of all its processes
        pid, status, resources = os.wait4(child.pid, os.WNOHANG)
        if pid:
            break
        try:
            processes = [root, *root.children(recursive=True)]
        except psutil.NoSuchProcess:
            processes = []
        memory = 0
        for process in processes:
            try:
                in_memory, on_disk = usage(process)
            except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                continue  # it ended while we were looking at it
            memory += in_memory
            written[process.pid] = max(on_disk, written.get(process.pid, 0))
        if memory:
            samples.append((round(time.perf_counter() - start, 2), memory))
        time.sleep(INTERVAL)

    seconds = time.perf_counter() - start
    child.returncode = os.waitstatus_to_exitcode(status)
    listener.join()

    cpu_seconds = resources.ru_utime + resources.ru_stime
    peak = max((memory for _, memory in samples), default=0)
    return {
        "exit_code": child.returncode,
        "seconds": round(seconds, 2),
        "cpu_seconds": round(cpu_seconds, 1),
        "cores": round(cpu_seconds / seconds, 1),
        "peak_memory_mb": round(peak / 1e6),
        "disk_written_mb": round(sum(written.values()) / 1e6),
        "samples": samples,
        "lines": lines,
    }


if __name__ == "__main__":
    if len(sys.argv) < 4 or sys.argv[2] != "--":
        sys.exit("Usage: python benchmarks/measure.py <output.json> -- <command>")
    result = measure(sys.argv[3:])
    Path(sys.argv[1]).write_text(json.dumps(result))
    print("\n".join(text for _, text in result["lines"]))
    for name in ("seconds", "cpu_seconds", "cores", "peak_memory_mb", "disk_written_mb"):
        print(f"{name:16} {result[name]:>10,}")
    sys.exit(result["exit_code"])
