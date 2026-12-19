"""Say what each streaming query was doing when the job stopped.

Spark writes a batch's plan (offsets/N) before running it and its commit
(commits/N) after; a plan without a commit is the batch that was in flight.
For the events query this also says whether that batch's PostgreSQL
transaction had committed, which decides what the restart will do:

  committed     the rows are already stored; the replayed batch inserts none
  not committed the transaction rolled back; the replayed batch inserts them

Run it after the job stops and before restarting it: once restarted, the
replay stores the same batch under the same number and the two cases look alike.

    docker compose exec spark python3 /opt/kloudkart/jobs/tools/inflight.py \
        --checkpoints /opt/kloudkart/checkpoints
"""

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import psycopg


def batch_numbers(folder):
    """Batch numbers that have a file in a checkpoint log folder."""
    return sorted(int(path.name) for path in folder.iterdir() if path.name.isdigit())


def planned_at(query_folder, batch):
    lines = (query_folder / "offsets" / str(batch)).read_text(encoding="utf-8").splitlines()
    millis = json.loads(lines[1])["batchTimestampMs"]
    return datetime.fromtimestamp(millis / 1000, timezone.utc)


def files_in_batch(query_folder, batch):
    """Feed files the file source assigned to a batch, from its log or the compacted log."""
    sources = query_folder / "sources" / "0"
    for name in (str(batch), f"{batch}.compact"):
        log = sources / name
        if log.exists():
            lines = log.read_text(encoding="utf-8").splitlines()[1:]
            entries = [json.loads(line) for line in lines]
            return sorted(Path(entry["path"]).name for entry in entries
                          if entry["batchId"] == batch)
    return []


def report(query_folder, connection):
    planned = batch_numbers(query_folder / "offsets")
    committed = batch_numbers(query_folder / "commits")
    if not planned:
        print(f"{query_folder.name}: no batch planned yet")
        return
    last_planned, last_committed = planned[-1], committed[-1] if committed else None
    print(f"{query_folder.name}: last batch planned {last_planned} "
          f"(at {planned_at(query_folder, last_planned):%H:%M:%S} UTC), "
          f"last committed {last_committed}")
    if last_planned == last_committed:
        print("  nothing in flight: every planned batch finished")
        return
    files = files_in_batch(query_folder, last_planned)
    print(f"  in flight: batch {last_planned}, {len(files)} file(s): "
          f"{', '.join(files[:5])}{' ...' if len(files) > 5 else ''}")
    if query_folder.name != "events":
        print("  on restart Spark reruns it from the saved state and rewrites the same totals")
        return
    stored = connection.execute(
        "SELECT count(*) FROM ingested_files WHERE source_file = ANY(%s)", (files,)).fetchone()[0]
    if stored == len(files):
        print("  its PostgreSQL transaction had committed: on restart Spark reruns the batch "
              "and inserts no new rows")
    elif stored == 0:
        print("  its PostgreSQL transaction had not committed: on restart Spark reruns the "
              "batch and inserts its rows once")
    else:
        print(f"  {stored} of {len(files)} files are recorded from an earlier load; on restart "
              "the rest are inserted once")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--checkpoints", type=Path, required=True,
                        help="the job's checkpoint folder")
    args = parser.parse_args()
    if not args.checkpoints.is_dir():
        parser.error(f"{args.checkpoints} is not a folder")
    with psycopg.connect() as connection:
        for query_folder in sorted(path for path in args.checkpoints.iterdir()
                                   if (path / "offsets").is_dir()):
            report(query_folder, connection)


if __name__ == "__main__":
    main()
