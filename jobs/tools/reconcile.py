"""Prove the tables hold exactly what the landed files say, nothing lost or counted twice.

Re-reads every file in the landing folder with the standard library, applies the
rules in profile_feed.py, and recomputes each event's key the way the job
defines it (feed_rules.event_key) without any Spark code. It then compares:

  raw events     the set of event keys in shopper_events with the set expected
  quarantine     the set of raw-line keys in quarantined_rows
  files          every landed file in ingested_files with its row count
  scoreboard     every minute and category against the expected counts: each
                 distinct event once, left out only when it reached the
                 scoreboard query older than the previous batch's watermark

Run it when no file is waiting to be loaded; it exits 1 if anything differs.

    docker compose exec spark python3 /opt/kloudkart/jobs/tools/reconcile.py \
        --landing /opt/kloudkart/landing --checkpoints /opt/kloudkart/checkpoints

For the topic version of the job, --landing is a copy of the topic made by
dump_topic.py, and each message's micro-batch comes from its offset:

    docker compose exec -e PGOPTIONS="-c search_path=topic" spark sh -c \
        'cd /opt/kloudkart/jobs/tools && python3 reconcile.py --source topic \
         --landing /tmp/topic_dump --checkpoints /opt/kloudkart/checkpoints/topic'
"""

import argparse
import csv
import hashlib
import json
import re
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import psycopg

from profile_feed import EVENT_TYPES, FEED_COLUMNS, outcome, parse_event_time, unit_price_ghs

HEADER_PREFIX = "event_id,"
# The job reads columns by position and accepts a row of 12 columns, or 13 with
# ab_variant, whatever the file's header says (feed_rules.ACCEPTED_WIDTHS): a file
# headed with ab_variant can hold rows without it, and topic messages have no header.
WIDE_COLUMNS = FEED_COLUMNS + ["ab_variant"]
EVENT_TYPE_COLUMNS = {"view": "views", "cart_add": "cart_adds", "purchase": "purchases"}


def sha256(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def event_key(record, event_time):
    """The same text feed_rules.event_key hashes: ID and cleaned content, '|' between."""
    quantity = record["quantity"] if re.fullmatch(r"-?\d+", record["quantity"]) else ""
    parts = [
        record["event_id"], event_time.strftime("%Y-%m-%dT%H:%M:%S"), record["session_id"],
        record["customer_id"], record["product_id"],
        EVENT_TYPES[record["event_type"].lower()], quantity, unit_price_ghs(record) or "",
    ]
    return sha256("|".join(parts))


def read_landing(landing, catalog):
    """Expected events, quarantined lines and per-file row counts from the files themselves.

    Each event remembers every (file, line) it arrived in, so the scoreboard check can
    find the micro-batch that first read it: by file for the folder, by message for
    the topic.
    """
    events, rejects, files, rows = {}, set(), {}, 0
    for path in sorted(landing.glob("events_*.csv")):
        lines = path.read_text(encoding="utf-8").splitlines()
        body = lines[1:] if lines and lines[0].startswith(HEADER_PREFIX) else lines
        files[path.name] = len(body)
        for number, line in enumerate(body):
            rows += 1
            values = next(csv.reader([line]), [])
            columns = WIDE_COLUMNS if len(values) == len(WIDE_COLUMNS) else FEED_COLUMNS
            record = dict(zip(columns, values), _width=len(values), _columns=columns)
            for column in FEED_COLUMNS:
                record.setdefault(column, "")
            if outcome(record, catalog).startswith("quarantine"):
                rejects.add(sha256(line))
                continue
            event_time = parse_event_time(record["event_time"])
            key = event_key(record, event_time)
            event = events.setdefault(key, {
                "event_time": event_time, "arrivals": set(),
                "event_type": EVENT_TYPES[record["event_type"].lower()],
                "category": catalog[record["product_id"]][0],
            })
            event["arrivals"].add((path.name, number))
    return events, rejects, files, rows


def file_batches(checkpoints, query):
    """(file, line) to the scoreboard batch that read it, from the query's file-source log."""
    batch_of = {}
    for log in (checkpoints / query / "sources" / "0").iterdir():
        # Hidden .crc files beside each log entry are Spark's binary checksums.
        if log.name.startswith("."):
            continue
        for line in log.read_text(encoding="utf-8").splitlines()[1:]:
            entry = json.loads(line)
            batch_of[Path(entry["path"]).name] = entry["batchId"]
    return lambda name, _line: batch_of.get(name)


def message_batches(checkpoints, query, landing):
    """(file, line) to the scoreboard batch that read it, for a copy of the topic.

    Each micro-batch's entry in the offset log ends with the offset, per partition,
    it read up to (exclusive); dump_topic.py recorded every row's partition and offset.
    """
    ends = []
    for log in (checkpoints / query / "offsets").iterdir():
        if log.name.isdigit():
            positions = json.loads(log.read_text(encoding="utf-8").splitlines()[2])
            ends.append((int(log.name), next(iter(positions.values()))))
    ends.sort()
    batch_of = {}
    with (landing / "messages.csv").open(newline="") as handle:
        for row in csv.DictReader(handle):
            offset, partition = int(row["offset"]), row["partition"]
            batch_of[(row["batch_file"], int(row["line"]))] = next(
                (batch for batch, end in ends if offset < end.get(partition, 0)), None)
    return lambda name, line: batch_of.get((name, line))


def expected_scoreboard(events, batch_of, watermarks):
    """Counts per (minute, category, column), and the events left out as too late."""
    counts, too_late, unknown = Counter(), Counter(), set()
    for event in events.values():
        # The scoreboard first saw an event in the earliest batch that read any copy of it.
        batches = [batch_of(name, line) for name, line in event["arrivals"]]
        if None in batches:
            unknown.update(name for name, line in event["arrivals"]
                           if batch_of(name, line) is None)
            continue
        batch = min(batches)
        if batch not in watermarks:
            unknown.add(f"batch {batch}")
            continue
        # With two stateful steps (de-duplication, then counting) Spark drops a late row
        # against the watermark the previous batch ran with, not the batch's own. It shows
        # after a fresh start: batch 0 runs with none, so batch 1 drops nothing.
        watermark = watermarks.get(batch - 1)
        if watermark is not None and event["event_time"] < watermark:
            too_late[event["event_type"]] += 1
            continue
        minute = event["event_time"].replace(second=0, microsecond=0)
        counts[(minute, event["category"], EVENT_TYPE_COLUMNS[event["event_type"]])] += 1
    return counts, too_late, unknown


def naive_utc(stamp):
    return stamp.astimezone(timezone.utc).replace(tzinfo=None) if stamp else None


def read_database(query, table):
    with psycopg.connect() as connection:
        run = connection.execute
        catalog = {row[0]: (row[1], str(row[2])) for row in
                   run("SELECT product_id, category, unit_price_ghs FROM product_catalog")}
        event_keys = dict(run("SELECT event_key, event_type FROM shopper_events"))
        reject_keys = {row[0] for row in run("SELECT quarantine_key FROM quarantined_rows")}
        files = dict(run("SELECT source_file, rows_read FROM ingested_files"))
        watermarks = {row[0]: naive_utc(row[1]) for row in run(
            "SELECT batch_id, watermark FROM stream_progress WHERE query_name = %s", (query,))}
        board = Counter()
        for minute, category, views, cart_adds, purchases in run(
                f"SELECT window_start, category, views, cart_adds, purchases FROM {table}"):
            for column, count in (("views", views), ("cart_adds", cart_adds),
                                  ("purchases", purchases)):
                if count:
                    board[(naive_utc(minute), category, column)] = count
    return catalog, event_keys, reject_keys, files, watermarks, board


def check(results, name, passed, detail):
    results.append(passed)
    print(f"  {'PASS' if passed else 'FAIL'}  {name}: {detail}")


def reconcile(landing, checkpoints, query, table, source):
    catalog, db_events, db_rejects, db_files, watermarks, board = read_database(query, table)
    events, rejects, files, rows = read_landing(landing, catalog)
    print(f"Reconciled at {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC")
    print(f"Landing folder: {len(files):,} files, {rows:,} rows; expected "
          f"{len(events):,} distinct events and {len(rejects):,} distinct quarantined lines")
    by_type = Counter(event["event_type"] for event in events.values())
    print("Expected events: " + ", ".join(f"{by_type[t]:,} {t}" for t in EVENT_TYPE_COLUMNS))

    results = []
    print("\nRaw events and quarantine")
    missing = events.keys() - db_events.keys()
    extra = db_events.keys() - events.keys()
    check(results, "shopper_events", not missing and not extra,
          f"{len(db_events):,} rows; {len(missing):,} expected keys missing, "
          f"{len(extra):,} keys not in the feed")
    stored = Counter(db_events.values())
    print("        stored: " + ", ".join(f"{stored[t]:,} {t}" for t in EVENT_TYPE_COLUMNS))
    check(results, "quarantined_rows", db_rejects == rejects,
          f"{len(db_rejects):,} rows; {len(rejects - db_rejects):,} missing, "
          f"{len(db_rejects - rejects):,} unexpected")
    unloaded = sorted(files.keys() - db_files.keys())
    wrong = sorted(name for name in files.keys() & db_files.keys()
                   if files[name] != db_files[name])
    check(results, "ingested_files", not unloaded and not wrong,
          f"{len(db_files):,} files; {len(unloaded):,} not loaded {unloaded[:3]}, "
          f"{len(wrong):,} with a different row count")

    print(f"\nScoreboard: query {query}, table {table}")
    expected, too_late, unknown = expected_scoreboard(
        events, file_batches(checkpoints, query) if source == "folder"
        else message_batches(checkpoints, query, landing), watermarks)
    if unknown:
        check(results, "batches known", False, f"no scoreboard batch or watermark for "
              f"{len(unknown):,}: {sorted(unknown)[:3]}")
    differing = {cell for cell in expected.keys() | board.keys() if expected[cell] != board[cell]}
    raw_cells = Counter()
    for event in events.values():
        minute = event["event_time"].replace(second=0, microsecond=0)
        raw_cells[(minute, event["category"], EVENT_TYPE_COLUMNS[event["event_type"]])] += 1
    over = [cell for cell in board if board[cell] > raw_cells[cell]]
    check(results, "never above the raw events", not over,
          f"{len(over):,} of {len(board):,} minute-category counts exceed the distinct events")
    check(results, "equal to the expected counts", not differing,
          f"{len(differing):,} minute-category counts differ; totals "
          + ", ".join(f"{sum(c for k, c in board.items() if k[2] == col):,} {col}"
                      for col in EVENT_TYPE_COLUMNS.values()))
    print("        left out as later than the watermark: "
          + ", ".join(f"{too_late[t]:,} {t}" for t in EVENT_TYPE_COLUMNS))

    verdict = "everything matches" if all(results) else "MISMATCH"
    print(f"\nResult: {verdict}")
    return all(results)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--landing", type=Path, required=True,
                        help="folder of events_*.csv, or dump_topic.py's copy of the topic")
    parser.add_argument("--source", choices=["folder", "topic"], default="folder",
                        help="what the job read: the landing folder or the topic")
    parser.add_argument("--checkpoints", type=Path, required=True,
                        help="the job's checkpoint folder")
    parser.add_argument("--scoreboard-query", default="scoreboard",
                        help="the scoreboard query's name, also its checkpoint folder")
    parser.add_argument("--scoreboard-table", default="category_scoreboard",
                        help="the table that query writes")
    args = parser.parse_args()
    for folder in (args.landing, args.checkpoints):
        if not folder.is_dir():
            parser.error(f"{folder} is not a folder")
    if args.source == "topic" and not (args.landing / "messages.csv").is_file():
        parser.error(f"{args.landing} has no messages.csv; make it with dump_topic.py")
    sys.exit(0 if reconcile(args.landing, args.checkpoints, args.scoreboard_query,
                            args.scoreboard_table, args.source) else 1)


if __name__ == "__main__":
    main()
