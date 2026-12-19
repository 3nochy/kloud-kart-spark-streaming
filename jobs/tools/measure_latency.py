"""Landed-to-queryable time for every file that landed in a time window.

A file's landed time is its modification time when the generator renamed it
into the landing folder; its queryable time is ingested_files.loaded_at,
written in the same transaction as the file's events, moments before the
commit that makes them visible. Both clocks are the same machine's: WSL and
the Docker containers share one kernel.

    docker compose exec spark python3 /opt/kloudkart/jobs/tools/measure_latency.py \
        --since "2026-12-19 12:30:00" --until "2026-12-19 12:50:00"
"""

import argparse
import statistics
from datetime import datetime, timezone

import psycopg

from folder_speed import container_limits

FRESHNESS_TARGET_SECONDS = 30


def percentile(sorted_values, fraction):
    """Nearest-rank percentile, so every reported figure is one real file's time."""
    rank = max(1, round(fraction * len(sorted_values)))
    return sorted_values[rank - 1]


def utc(text):
    return datetime.fromisoformat(text).replace(tzinfo=timezone.utc)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--since", type=utc, required=True, help="UTC, files landed from here")
    parser.add_argument("--until", type=utc, required=True, help="UTC, files landed before here")
    args = parser.parse_args()
    if args.until <= args.since:
        parser.error("--until must be after --since")

    with psycopg.connect() as connection:
        files = connection.execute(
            "SELECT source_file, file_landed_at, "
            "extract(epoch FROM loaded_at - file_landed_at)::float8 "
            "FROM ingested_files WHERE file_landed_at >= %s AND file_landed_at < %s "
            "ORDER BY file_landed_at", (args.since, args.until)).fetchall()
        batches = [row[0] / 1000 for row in connection.execute(
            "SELECT duration_ms FROM stream_progress WHERE query_name = 'events' "
            "AND batch_started_at >= %s AND batch_started_at < %s AND input_rows > 0",
            (args.since, args.until))]
    if not files:
        parser.error("no file landed in that window")

    cpus, memory = container_limits()
    seconds = sorted(row[2] for row in files)
    late = [row for row in files if row[2] > FRESHNESS_TARGET_SECONDS]
    print(f"Window {args.since:%Y-%m-%d %H:%M:%S} to {args.until:%H:%M:%S} UTC; "
          f"spark container {cpus} CPUs, {memory}")
    print(f"Files: {len(files):,}")
    print("Landed to queryable (s): "
          f"min {seconds[0]:.1f}, median {percentile(seconds, 0.5):.1f}, "
          f"p95 {percentile(seconds, 0.95):.1f}, p99 {percentile(seconds, 0.99):.1f}, "
          f"max {seconds[-1]:.1f}, mean {statistics.fmean(seconds):.1f}")
    print(f"Files over {FRESHNESS_TARGET_SECONDS} s: {len(late):,}")
    for name, landed, latency in late[:10]:
        print(f"  {name}  landed {landed:%H:%M:%S}  {latency:.1f} s")
    if batches:
        batches.sort()
        print(f"Events batches with data: {len(batches):,}; duration (s) median "
              f"{percentile(batches, 0.5):.1f}, p95 {percentile(batches, 0.95):.1f}, "
              f"max {batches[-1]:.1f}")


if __name__ == "__main__":
    main()
