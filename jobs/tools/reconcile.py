"""Prove the tables hold exactly what the landed files say, nothing lost or counted twice.

Re-reads every file in the landing folder with the standard library, applies the
rules in profile_feed.py, and recomputes each event's key the way the job
defines it (feed_rules.event_key) without any Spark code. It then compares:

  raw events     the set of event keys in shopper_events with the set expected
  quarantine     the set of raw-line keys in quarantined_rows
  files          every landed file in ingested_files with its row count
  scoreboard     every window and category against the expected counts: each
                 distinct event once, left out only when it reached the
                 scoreboard query older than the previous batch's watermark

It can run while the feed is live. It reads the tables at one moment, so events,
file records and scoreboard batches agree with each other, and checks the files that
moment had loaded and the scoreboard batches it had finished. A file still waiting a
minute after it landed, or one the scoreboard has not read two minutes after, is a
failure. It exits 1 if anything differs.

    docker compose exec spark python3 /opt/kloudkart/jobs/tools/reconcile.py \
        --landing /opt/kloudkart/landing --checkpoints /opt/kloudkart/checkpoints

For the topic version of the job, --landing is a copy of the topic made by
dump_topic.py, and each message's micro-batch comes from its offset. Every message in
the copy is expected, so run it once the job has read the whole topic:

    docker compose exec -e PGOPTIONS="-c search_path=topic" spark sh -c \
        'cd /opt/kloudkart/jobs/tools && python3 reconcile.py --source topic \
         --landing /tmp/topic_dump --checkpoints /opt/kloudkart/checkpoints/topic'
"""

import argparse
import csv
import hashlib
import json
import re
import shlex
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg

from profile_feed import EVENT_TYPES, FEED_COLUMNS, outcome, parse_event_time, unit_price_ghs

HEADER_PREFIX = "event_id,"
# The job reads columns by position and accepts a row of 12 columns, or 13 with
# ab_variant, whatever the file's header says (feed_rules.ACCEPTED_WIDTHS): a file
# headed with ab_variant can hold rows without it, and topic messages have no header.
WIDE_COLUMNS = FEED_COLUMNS + ["ab_variant"]
EPOCH = datetime(1970, 1, 1)
# On a live feed the newest files are still on their way in. A file is only a failure
# once it has waited longer than this to be loaded (twice the freshness target)...
LOAD_GRACE = timedelta(seconds=60)
# ...or, for the scoreboard, to be read: a 30-second trigger plus a slow batch.
SCOREBOARD_GRACE = timedelta(seconds=120)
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


def read_landing(landing, catalog, names):
    """Expected events, quarantined lines and per-file row counts from the named files.

    Each event remembers every (file, line) it arrived in, so the scoreboard check can
    find the micro-batch that first read it: by file for the folder, by message for
    the topic.
    """
    events, rejects, files, rows = {}, {}, {}, 0
    for name in sorted(names):
        path = landing / name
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
                rejects.setdefault(sha256(line), set()).add(path.name)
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
    with (landing / "messages.csv").open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            offset, partition = int(row["offset"]), row["partition"]
            batch_of[(row["batch_file"], int(row["line"]))] = next(
                (batch for batch, end in ends if offset < end.get(partition, 0)), None)
    return lambda name, line: batch_of.get((name, line))


def window_start(stamp, minutes):
    """Start of the tumbling window holding stamp; Spark aligns windows to the epoch."""
    size = minutes * 60
    seconds = (stamp - EPOCH).total_seconds()
    return EPOCH + timedelta(seconds=seconds - seconds % size)


def expected_scoreboard(events, batch_of, watermarks, window_minutes):
    """Counts per (window, category, column), and the events left out as too late.

    Only batches the scoreboard had finished (those in watermarks) count; an event
    whose copies it has not finished reading yet is not expected on the board yet.
    """
    counts, too_late = Counter(), Counter()
    for event in events.values():
        # The scoreboard first saw an event in the earliest batch that read any copy of it.
        batches = [batch_of(name, line) for name, line in event["arrivals"]]
        finished = [batch for batch in batches if batch in watermarks]
        if not finished:
            continue
        batch = min(finished)
        # With two stateful steps (de-duplication, then counting) Spark drops a late row
        # against the watermark the previous batch ran with, not the batch's own. It shows
        # after a fresh start: batch 0 runs with none, so batch 1 drops nothing.
        watermark = watermarks.get(batch - 1)
        if watermark is not None and event["event_time"] < watermark:
            too_late[event["event_type"]] += 1
            continue
        window = window_start(event["event_time"], window_minutes)
        counts[(window, event["category"], EVENT_TYPE_COLUMNS[event["event_type"]])] += 1
    return counts, too_late


def naive_utc(stamp):
    return stamp.astimezone(timezone.utc).replace(tzinfo=None) if stamp else None


def read_database(query, table):
    """Every table the check needs, read in one transaction so they agree with each other."""
    with psycopg.connect() as connection:
        connection.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        run = connection.execute
        snapshot = naive_utc(run("SELECT now()").fetchone()[0])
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
    return snapshot, catalog, event_keys, reject_keys, files, watermarks, board


def check(results, name, passed, detail):
    results.append(passed)
    print(f"  {'PASS' if passed else 'FAIL'}  {name}: {detail}")


def per_event_type(counts):
    """'N view, N cart_add, N purchase' from counts keyed by event type."""
    return ", ".join(f"{counts[event_type]:,} {event_type}" for event_type in EVENT_TYPE_COLUMNS)


def landed_at(path):
    return datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).replace(tzinfo=None)


def reconcile(landing, checkpoints, query, table, source, window_minutes):
    snapshot, catalog, db_events, db_rejects, db_files, watermarks, board = \
        read_database(query, table)
    # Listed after the snapshot, so a file loaded meanwhile is simply not counted yet.
    landed = {path.name: path for path in landing.glob("events_*.csv")}
    if source == "folder":
        arriving = {name for name, path in landed.items()
                    if name not in db_files and landed_at(path) > snapshot - LOAD_GRACE}
    else:
        arriving = set()
    checked = landed.keys() - arriving
    if source == "folder":
        batch_of = file_batches(checkpoints, query)
        # The two queries run independently: the scoreboard may have finished a file
        # the events query has not committed yet, so its rows are expected on the board.
        read_early = {name for name in arriving if batch_of(name, 0) in watermarks}
    else:
        batch_of = message_batches(checkpoints, query, landing)
        read_early = set()
    events, rejects, files, rows = read_landing(landing, catalog, checked | read_early)
    raw_events = {key: event for key, event in events.items()
                  if any(name in checked for name, _ in event["arrivals"])}
    raw_rejects = {key for key, names in rejects.items() if names & checked}
    files = {name: count for name, count in files.items() if name in checked}
    rows = sum(files.values())
    print(f"Reconciled at {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC against the "
          f"tables as they stood at {snapshot:%H:%M:%S}")
    print(f"Landing folder: {len(files):,} files, {rows:,} rows; expected "
          f"{len(raw_events):,} distinct events and {len(raw_rejects):,} distinct quarantined "
          "lines")
    if arriving:
        print(f"Still arriving, not checked: {len(arriving):,} file(s) that landed less than "
              f"{LOAD_GRACE.seconds} s before the snapshot")
    by_type = Counter(event["event_type"] for event in raw_events.values())
    print("Expected events: " + per_event_type(by_type))

    results = []
    print("\nRaw events and quarantine")
    missing = raw_events.keys() - db_events.keys()
    extra = db_events.keys() - raw_events.keys()
    check(results, "shopper_events", not missing and not extra,
          f"{len(db_events):,} rows; {len(missing):,} expected keys missing, "
          f"{len(extra):,} keys not in the feed")
    stored = Counter(db_events.values())
    print("        stored: " + per_event_type(stored))
    check(results, "quarantined_rows", db_rejects == raw_rejects,
          f"{len(db_rejects):,} rows; {len(raw_rejects - db_rejects):,} missing, "
          f"{len(db_rejects - raw_rejects):,} unexpected")
    unloaded = sorted(files.keys() - db_files.keys())
    wrong = sorted(name for name in files.keys() & db_files.keys()
                   if files[name] != db_files[name])
    check(results, "ingested_files", not unloaded and not wrong,
          f"{len(db_files):,} files; {len(unloaded):,} not loaded {unloaded[:3]}, "
          f"{len(wrong):,} with a different row count")

    print(f"\nScoreboard: query {query}, table {table}, {window_minutes}-minute windows")
    if source == "folder":
        unread = sorted(name for name in files if batch_of(name, 0) not in watermarks
                        and landed_at(landed[name]) <= snapshot - SCOREBOARD_GRACE)
        check(results, "read every file", not unread,
              f"{len(unread):,} file(s) loaded but not read by a finished scoreboard batch "
              f"{SCOREBOARD_GRACE.seconds} s after landing {unread[:3]}")
    expected, too_late = expected_scoreboard(events, batch_of, watermarks, window_minutes)
    differing = {cell for cell in expected.keys() | board.keys() if expected[cell] != board[cell]}
    raw_cells = Counter()
    for event in events.values():
        window = window_start(event["event_time"], window_minutes)
        raw_cells[(window, event["category"], EVENT_TYPE_COLUMNS[event["event_type"]])] += 1
    over = [cell for cell in board if board[cell] > raw_cells[cell]]
    check(results, "never above the raw events", not over,
          f"{len(over):,} of {len(board):,} window-category counts exceed the distinct events")
    board_totals = Counter()
    for (_, _, column), count in board.items():
        board_totals[column] += count
    check(results, "equal to the expected counts", not differing,
          f"{len(differing):,} window-category counts differ; totals "
          + ", ".join(f"{board_totals[column]:,} {column}"
                      for column in EVENT_TYPE_COLUMNS.values()))
    print("        left out as later than the watermark: " + per_event_type(too_late))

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
    parser.add_argument("--window-minutes", type=int, default=1,
                        help="the scoreboard's window length (SCOREBOARD_WINDOW in the job)")
    args = parser.parse_args()
    for folder in (args.landing, args.checkpoints):
        if not folder.is_dir():
            parser.error(f"{folder} is not a folder")
    if args.source == "topic" and not (args.landing / "messages.csv").is_file():
        parser.error(f"{args.landing} has no messages.csv; make it with dump_topic.py")
    if args.window_minutes < 1:
        parser.error("--window-minutes must be 1 or more")
    # The output is kept as evidence, so it starts with the command that produced it.
    print(f"Command: python3 reconcile.py {shlex.join(sys.argv[1:])}")
    sys.exit(0 if reconcile(args.landing, args.checkpoints, args.scoreboard_query,
                            args.scoreboard_table, args.source, args.window_minutes) else 1)


if __name__ == "__main__":
    main()
