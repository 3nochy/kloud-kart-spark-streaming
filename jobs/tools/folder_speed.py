"""Time how fast a folder takes small files and lists them back.

Spark's file source lists the whole landing folder on every trigger, and the
checkpoint writes several small files per batch, so a slow folder adds to
landed-to-queryable time on every batch. This writes N small files into a
scratch folder under each given path, times listing them with their sizes, and
deletes them again.

    docker compose exec spark python3 /opt/kloudkart/jobs/tools/folder_speed.py \
        /opt/kloudkart/landing /opt/kloudkart/jobs /tmp > evidence/folder_speed.txt
"""

import argparse
import os
import shutil
import statistics
import time
from pathlib import Path

LISTING_REPEATS = 5
SCRATCH_NAME = "folder_speed_scratch"
FILE_CONTENT = "event_id,event_time\ne-1,2026-12-19 10:40:51\n"


def container_limits():
    """CPU and memory this process may use, from the cgroup the container runs in."""
    quota, period = Path("/sys/fs/cgroup/cpu.max").read_text().split()
    memory = Path("/sys/fs/cgroup/memory.max").read_text().strip()
    cpus = "unlimited" if quota == "max" else f"{int(quota) / int(period):g}"
    mib = "unlimited" if memory == "max" else f"{int(memory) // 2**20} MiB"
    return cpus, mib


def measure(parent, count):
    scratch = parent / SCRATCH_NAME
    scratch.mkdir()
    try:
        started = time.perf_counter()
        for number in range(count):
            (scratch / f"events_{number:06d}.csv").write_text(FILE_CONTENT)
        write_seconds = time.perf_counter() - started
        listings = []
        for _ in range(LISTING_REPEATS):
            started = time.perf_counter()
            for entry in os.scandir(scratch):
                entry.stat()
            listings.append(time.perf_counter() - started)
    finally:
        shutil.rmtree(scratch)
    return write_seconds, statistics.median(listings)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("folders", nargs="+", type=Path, help="existing folders to test")
    parser.add_argument("--files", type=int, default=3000, help="small files to write")
    args = parser.parse_args()
    for folder in args.folders:
        if not folder.is_dir() or (folder / SCRATCH_NAME).exists():
            parser.error(f"{folder} is not a folder, or already holds {SCRATCH_NAME}")

    cpus, memory = container_limits()
    print(f"Measured in the spark container: {cpus} CPUs, {memory}; {args.files:,} files each; "
          f"listing time is the median of {LISTING_REPEATS}")
    print(f"{'folder':<28} {'write all (s)':>14} {'list and stat (ms)':>19}")
    for folder in args.folders:
        write_seconds, list_seconds = measure(folder, args.files)
        print(f"{str(folder):<28} {write_seconds:>14.2f} {list_seconds * 1000:>19.0f}")


if __name__ == "__main__":
    main()
