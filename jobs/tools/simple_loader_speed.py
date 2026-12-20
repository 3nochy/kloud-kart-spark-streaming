"""How fast a plain one-process loader, with no Spark, could do the job's work.

The simpler design weighed in decisions/ADR-001-is-spark-justified.md: one Python process
that polls the landing folder, applies the same rules, writes new events to Postgres with
the same ON CONFLICT key, and leaves the scoreboard to a SQL query over shopper_events.
This times its three parts on real feed files, single-threaded, so it uses one CPU:

  parse       read the first --files landed files and apply profile_feed's rules and
              the job's event key to every row
  write       COPY those events into a staging table and INSERT them into shopper_events
              with the job's ON CONFLICT, in a transaction that is rolled back, so the
              table is unchanged; keys are re-hashed so every row is a real insert
  scoreboard  per-minute, per-category counts for the latest hour in shopper_events

    docker compose exec spark sh -c 'cd /opt/kloudkart/jobs/tools && \
        python3 simple_loader_speed.py --landing /opt/kloudkart/landing --files 400'
"""

import argparse
import csv
import resource
import statistics
import time
from datetime import timezone
from pathlib import Path

import psycopg

from folder_speed import container_limits
from profile_feed import EVENT_TYPES, FEED_COLUMNS, outcome, parse_event_time, unit_price_ghs
from reconcile import HEADER_PREFIX, event_key, sha256

EVENT_COLUMNS = ["event_key", "event_id", "event_time", "session_id", "customer_id",
                 "product_id", "category", "feed_category", "event_type", "quantity",
                 "unit_price_ghs", "device", "city", "source_file"]
SCOREBOARD_RUNS = 5
SCOREBOARD_SQL = """
SELECT date_trunc('minute', event_time) AS window_start, category,
       count(*) FILTER (WHERE event_type = 'view') AS views,
       count(*) FILTER (WHERE event_type = 'cart_add') AS cart_adds,
       count(*) FILTER (WHERE event_type = 'purchase') AS purchases
FROM shopper_events
WHERE event_time >= (SELECT max(event_time) FROM shopper_events) - interval '1 hour'
GROUP BY 1, 2
"""


def parse(paths, catalog):
    """The loader's per-row work: the rules, then one tuple per accepted event."""
    rows, events = 0, {}
    for path in paths:
        lines = path.read_text(encoding="utf-8").splitlines()
        header = next(csv.reader(lines[:1])) if lines and lines[0].startswith(HEADER_PREFIX) \
            else None
        for values in csv.reader(lines[1:] if header else lines):
            rows += 1
            columns = header or FEED_COLUMNS
            record = dict(zip(columns, values), _width=len(values), _columns=columns)
            for column in FEED_COLUMNS:
                record.setdefault(column, "")
            if outcome(record, catalog).startswith("quarantine"):
                continue
            event_time = parse_event_time(record["event_time"]).replace(tzinfo=timezone.utc)
            key = event_key(record, event_time)
            event_type = EVENT_TYPES[record["event_type"].lower()]
            priced = event_type != "view"
            events[key] = (
                key, record["event_id"], event_time, record["session_id"] or None,
                record["customer_id"] or None, record["product_id"],
                catalog[record["product_id"]][0], record["category"] or None, event_type,
                int(record["quantity"]) if priced else None,
                unit_price_ghs(record) if priced else None,
                record["device"] or None, record["city"].split(",")[0].strip() or None,
                path.name)
    return rows, list(events.values())


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--landing", type=Path, required=True)
    parser.add_argument("--files", type=int, required=True,
                        help="how many landed files to use, oldest first")
    args = parser.parse_args()
    paths = sorted(args.landing.glob("events_*.csv"))[:args.files]
    if len(paths) < args.files:
        parser.error(f"only {len(paths)} files in {args.landing}")

    with psycopg.connect() as connection:
        catalog = {row[0]: (row[1], str(row[2])) for row in connection.execute(
            "SELECT product_id, category, unit_price_ghs FROM product_catalog")}

        started = time.perf_counter()
        rows, events = parse(paths, catalog)
        parse_seconds = time.perf_counter() - started
        # a fresh key per event, so the timed INSERT does the full work of a new row
        events = [(sha256(event[0] + "|speed test"), *event[1:]) for event in events]

        started = time.perf_counter()
        with connection.transaction(force_rollback=True), connection.cursor() as cursor:
            cursor.execute("CREATE TEMP TABLE staged_events ON COMMIT DROP AS "
                           "SELECT * FROM shopper_events WITH NO DATA")
            with cursor.copy(f"COPY staged_events ({', '.join(EVENT_COLUMNS)}) "
                             "FROM STDIN") as copy:
                for event in events:
                    copy.write_row(event)
            cursor.execute(f"INSERT INTO shopper_events ({', '.join(EVENT_COLUMNS)}) "
                           f"SELECT {', '.join(EVENT_COLUMNS)} FROM staged_events "
                           "ON CONFLICT (event_key) DO NOTHING")
            inserted = cursor.rowcount
        write_seconds = time.perf_counter() - started

        hour_rows = connection.execute(
            f"SELECT sum(views + cart_adds + purchases) FROM ({SCOREBOARD_SQL}) AS cells"
        ).fetchone()[0]
        timings = []
        for _ in range(SCOREBOARD_RUNS):
            started = time.perf_counter()
            cells = len(connection.execute(SCOREBOARD_SQL).fetchall())
            timings.append(time.perf_counter() - started)

    cpus, memory = container_limits()
    print(f"Spark container {cpus} CPUs, {memory}; one Python process, so one CPU used")
    print(f"Files: {len(paths):,}; rows read: {rows:,}; distinct events: {len(events):,}")
    print(f"parse:      {parse_seconds:.2f} s = {rows / parse_seconds:,.0f} rows/s")
    print(f"write:      {inserted:,} rows inserted then rolled back in {write_seconds:.2f} s "
          f"= {inserted / write_seconds:,.0f} rows/s")
    print(f"both:       {rows / (parse_seconds + write_seconds):,.0f} rows/s end to end")
    print(f"scoreboard: {cells:,} minute-category cells over the latest hour of "
          f"shopper_events ({hour_rows:,} events); "
          f"median {statistics.median(timings) * 1000:.0f} ms of {SCOREBOARD_RUNS} runs")
    # ru_maxrss is in KiB on Linux; it includes holding every parsed event at once
    peak_mib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print(f"memory:     {peak_mib:,.0f} MiB peak for the whole run")


if __name__ == "__main__":
    main()
