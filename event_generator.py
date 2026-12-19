#!/usr/bin/env python3
"""
event_generator.py — Kloud Kart's shopper-event feed simulator.

This is the web team's simulator. In production, the storefront writes CSV
micro-batches of shopper events into a folder every few seconds; this reproduces
that, including the ways it misbehaves.

Run as shipped. You will be told which cohort to run under.

--------------------------------------------------------------------------------
USAGE
--------------------------------------------------------------------------------
    # a normal run: writes a file every ~3 seconds for 20 minutes
    python event_generator.py --cohort <your-cohort> --out ./landing

    # a shorter run while you are developing
    python event_generator.py --cohort <your-cohort> --out ./landing --minutes 3

    # flash sale: traffic doubles for a two-hour window, compressed
    python event_generator.py --cohort <your-cohort> --out ./landing --flash-sale

    # the incident from last month: re-upload an afternoon's files
    python event_generator.py --replay ./landing --out ./landing

    # emit as fast as possible, for load work (no sleeping between batches)
    python event_generator.py --cohort <your-cohort> --out ./landing --no-wait

    # load test at a target rate: about N events per second, for --minutes
    python event_generator.py --cohort <your-cohort> --out ./landing --rate 2000

    # publish to a Kafka-API topic (e.g. the Redpanda service), not a folder
    #   pip install kafka-python==3.0.11     (only needed for --sink kafka)
    python event_generator.py --cohort <your-cohort> --sink kafka \
        --bootstrap localhost:19092 --topic shopper-events

    # the re-upload incident, but onto the topic
    python event_generator.py --replay ./landing --sink kafka \
        --bootstrap localhost:19092 --topic shopper-events

Stop it with Ctrl-C. It is safe to run again into the same folder; sequence
numbers continue from what is already there.

--------------------------------------------------------------------------------
WHAT IT WRITES
--------------------------------------------------------------------------------
One CSV per micro-batch, named:

    events_<seq:06d>_<wallclock:%Y%m%dT%H%M%S>.csv

Header, when present:

    event_id,event_time,session_id,customer_id,product_id,category,
    event_type,quantity,unit_price,currency,device,city

Each batch holds roughly 40-120 rows.

With --sink kafka, nothing is written to the folder. Each row of a batch
becomes one message on the topic:

    key     : the session_id (no key when it is blank)
    value   : the row as one CSV line, UTF-8, no line ending, columns in
              the header order above (a batch may carry extra columns)
    headers : batch_file = the file name the batch would have had

No header line is published. The feed itself is generated exactly as in
folder mode: same cohort, same events.

"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import random
import shutil
import signal
import sys
import time
import datetime as dt
from pathlib import Path

HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id",
          "category", "event_type", "quantity", "unit_price", "currency",
          "device", "city"]

CATEGORIES = {
    "Phones and Accessories": ["Tecno Spark 20", "Infinix Hot 40", "Oraimo Power Bank",
                               "Samsung A15", "Silicone Case", "USB-C Fast Charger",
                               "Screen Protector", "itel A60"],
    "Appliances": ["Nasco Blender", "Midea Fan 16in", "Binatone Kettle",
                   "Hisense Chest Freezer", "Bruhm Microwave", "LG Washing Machine"],
    "Fashion": ["Ankara Dress", "Leather Sandals", "Denim Jacket", "Kente Stole",
                "Canvas Sneakers", "Cotton Shirt"],
    "Groceries": ["Frytol Oil 5L", "Perfumed Rice 25kg", "Voltic Water 750ml",
                  "Fanmilk Yoghurt", "Milo 800g", "Gino Tomato Paste"],
}
PRICES = {
    "Phones and Accessories": (18, 3200), "Appliances": (120, 6500),
    "Fashion": (25, 480), "Groceries": (4, 320),
}
DEVICES = ["android", "android", "android", "ios", "desktop", "mobile_web"]
CITIES = ["Accra", "Accra", "Kumasi", "Tema", "Takoradi", "Tamale", "Cape Coast",
          "Ho", "Sunyani", "Lagos"]

VIEW_SPELLINGS  = ["view", "view", "view", "View", "PAGE_VIEW", "product_view"]
CART_SPELLINGS  = ["add_to_cart", "add_to_cart", "add_to_cart", "cart_add", "AddToCart"]
BUY_SPELLINGS   = ["purchase", "purchase", "purchase", "Purchase", "PURCHASE", "checkout"]

RUNNING = True


def stop(_sig, _frm):
    global RUNNING
    RUNNING = False
    print("\nstopping after this batch...", file=sys.stderr)


# ------------------------------------------------------------------ the feed
class Feed:
    def __init__(self, cohort: str, out: Path, flash: bool, sink=None):
        # The cohort name is the only seed. Same cohort, same defects.
        self.rnd = random.Random(f"kloudkart::{cohort}")
        self.cohort = cohort
        self.out = out
        self.flash = flash
        self.sink = sink            # None = write files to the folder
        self.products = self._build_catalogue()
        self.sessions: dict[str, dict] = {}
        self.emitted_ids: list[str] = []
        self.seq = self._next_seq()
        self.n_rows = 0
        self.truth: list[dict] = []

    def _build_catalogue(self):
        cat = []
        pid = 9000
        for category, names in CATEGORIES.items():
            lo, hi = PRICES[category]
            for name in names:
                pid += 1
                cat.append({"product_id": pid, "name": name, "category": category,
                            "price": round(self.rnd.uniform(lo, hi), 2)})
        return cat

    def _next_seq(self) -> int:
        existing = sorted(self.out.glob("events_*.csv"))
        if not existing:
            return 1
        try:
            return max(int(p.name.split("_")[1]) for p in existing) + 1
        except (IndexError, ValueError):
            return len(existing) + 1

    # ------------------------------------------------------------- one event
    def _event(self, now: dt.datetime) -> list:
        r = self.rnd
        # a session either continues or a new shopper arrives
        if self.sessions and r.random() < 0.62:
            sid = r.choice(list(self.sessions))
            s = self.sessions[sid]
        else:
            sid = f"s-{r.getrandbits(40):010x}"
            s = {"customer_id": (f"c-{r.randint(100000, 199999)}"
                                 if r.random() < 0.58 else ""),
                 "product": r.choice(self.products),
                 "stage": 0,
                 "device": r.choice(DEVICES),
                 "city": r.choice(CITIES)}
            self.sessions[sid] = s
            if len(self.sessions) > 900:
                for k in list(self.sessions)[:300]:
                    del self.sessions[k]

        # funnel: view -> add_to_cart -> purchase, with realistic drop-off
        if s["stage"] == 0:
            kind = "view"
            if r.random() < 0.26:
                s["stage"] = 1
        elif s["stage"] == 1:
            kind = "add_to_cart"
            s["stage"] = 2 if r.random() < 0.42 else 3
        elif s["stage"] == 2:
            kind = "purchase"
            s["stage"] = 3
        else:
            kind = "view"
            s["product"] = r.choice(self.products)

        spellings = {"view": VIEW_SPELLINGS, "add_to_cart": CART_SPELLINGS,
                     "purchase": BUY_SPELLINGS}[kind]
        etype = r.choice(spellings)

        prod = s["product"]
        qty = 1 if kind == "view" else r.choices([1, 2, 3, 5], weights=[74, 17, 7, 2])[0]
        price = prod["price"]
        currency = "GHS"

        # event time
        ts = now - dt.timedelta(seconds=r.randint(0, 25))
        if r.random() < 0.030:                       # late by minutes
            ts = now - dt.timedelta(minutes=r.randint(2, 24))
        if r.random() < 0.004:                       # very late
            ts = now - dt.timedelta(hours=r.randint(2, 30))

        fmt = r.random()
        if fmt < 0.80:
            t = ts.strftime("%Y-%m-%d %H:%M:%S")
        elif fmt < 0.93:
            t = ts.strftime("%Y-%m-%dT%H:%M:%S+00:00")
        elif fmt < 0.985:
            t = str(int(ts.timestamp() * 1000))      # epoch millis
        else:
            t = ts.strftime("%d/%m/%Y %H:%M")        # the reporting export format

        eid = f"e-{r.getrandbits(52):013x}"
        self.emitted_ids.append(eid)
        if len(self.emitted_ids) > 60000:
            del self.emitted_ids[:20000]

        row = [eid, t, sid, s["customer_id"], prod["product_id"], prod["category"],
               etype, qty, f"{price:.2f}", currency, s["device"], s["city"]]

        if r.random() < 0.011:
            row[8] = f"{price * 100:.0f}"
            row[9] = "GHp"
        if r.random() < 0.006:
            row[8] = r.choice(["", "N/A", "null", "GHS 240.00", "1,240.00"])
        if r.random() < 0.005:
            row[7] = r.choice([0, -1, -2])
        if r.random() < 0.004:
            row[4] = ""
        if r.random() < 0.003:
            row[4] = r.randint(50000, 59999)
        if r.random() < 0.004:
            row[2] = ""
        if r.random() < 0.005:
            row[5] = r.choice(["phones & accessories", "PHONES AND ACCESSORIES",
                               "Phones and accessories", "Groceries ", "fashion"])
        if r.random() < 0.003:
            row[1] = r.choice(["", "0000-00-00 00:00:00", "not_a_date",
                               "2026-13-45 99:99:99"])
        if r.random() < 0.002:
            row[11] = f"{row[11]}, Greater Accra"
        return row

    # -------------------------------------------------------------- one batch
    def write_batch(self) -> Path:
        r = self.rnd
        now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
        n = r.randint(40, 120)
        if self.flash:
            n = int(n * r.uniform(1.8, 2.4))

        rows = [self._event(now) for _ in range(n)]

        if r.random() < 0.22 and rows:
            for _ in range(r.randint(1, 4)):
                rows.append(list(r.choice(rows)))

        if r.random() < 0.14 and len(self.emitted_ids) > 500:
            for _ in range(r.randint(1, 3)):
                old = list(r.choice(rows))
                old[0] = r.choice(self.emitted_ids[:-200])
                rows.append(old)

        r.shuffle(rows)

        write_header = True
        extra_column = False
        if r.random() < 0.020:
            write_header = False
        if r.random() < 0.015:
            extra_column = True

        self.seq += 1
        name = (f"events_{self.seq:06d}_"
                f"{dt.datetime.now().strftime('%Y%m%dT%H%M%S')}.csv")
        if self.sink is not None:
            return self._publish_batch(name, rows, write_header, extra_column)

        tmp = self.out / f".{name}.partial"
        final = self.out / name

        with tmp.open("w", newline="") as fh:
            w = csv.writer(fh)
            if write_header:
                w.writerow(HEADER + (["ab_variant"] if extra_column else []))
            for row in rows:
                out_row = list(row)
                if extra_column:
                    out_row.append(r.choice(["A", "B", ""]))
                if r.random() < 0.0025:
                    out_row = out_row[: r.randint(4, len(out_row) - 1)]
                w.writerow(out_row)

        if r.random() < 0.02:
            shutil.copyfile(tmp, final)
            tmp.unlink()
        else:
            tmp.rename(final)

        self.n_rows += len(rows)
        self.truth.append({"file": name, "rows": len(rows),
                           "header": write_header, "extra_column": extra_column})
        return final

    def _publish_batch(self, name, rows, write_header, extra_column) -> Path:
        """--sink kafka: the same batch, one message per row. It draws from the
        random stream exactly as the folder writer does, so the feed is the
        same whichever sink you choose."""
        r = self.rnd
        for row in rows:
            out_row = list(row)
            if extra_column:
                out_row.append(r.choice(["A", "B", ""]))
            if r.random() < 0.0025:
                out_row = out_row[: r.randint(4, len(out_row) - 1)]
            self.sink.send(key=str(row[2]), line=_csv_line(out_row),
                           batch_file=name)
        r.random()                  # the folder writer's rename draw
        self.sink.flush()
        self.n_rows += len(rows)
        self.truth.append({"file": name, "rows": len(rows),
                           "header": write_header, "extra_column": extra_column})
        return Path(name)


def _csv_line(fields) -> str:
    buf = io.StringIO()
    csv.writer(buf).writerow(fields)
    return buf.getvalue().rstrip("\r\n")


# -------------------------------------------------------------- kafka sink
class KafkaSink:
    """Publishes rows to a Kafka-API topic. kafka-python is imported here, not
    at the top, so folder mode needs nothing beyond the standard library."""

    def __init__(self, bootstrap: str, topic: str):
        try:
            from kafka import KafkaProducer
        except ImportError:
            sys.exit("--sink kafka needs the kafka-python package:\n"
                     "    pip install kafka-python==3.0.11")
        self.topic = topic
        self.producer = KafkaProducer(bootstrap_servers=bootstrap.split(","),
                                      acks="all", linger_ms=20)
        self.sent = 0

    def send(self, key: str, line: str, batch_file: str):
        self.producer.send(self.topic,
                           key=key.encode("utf-8") if key else None,
                           value=line.encode("utf-8"),
                           headers=[("batch_file", batch_file.encode("utf-8"))])
        self.sent += 1

    def flush(self):
        self.producer.flush()

    def close(self):
        self.producer.flush()
        self.producer.close()


# ------------------------------------------------------------------- replay
def replay(src: Path, out: Path, sink=None) -> int:
    """Re-upload an afternoon's files, exactly as happened in production during
    last month's outage. Same content, new filenames, new arrival times."""
    files = sorted(src.glob("events_*.csv"))
    if not files:
        print(f"no events_*.csv in {src}", file=sys.stderr)
        return 0
    window = files[-min(len(files), max(4, len(files) // 2)):]
    base = max(int(f.name.split("_")[1]) for f in files)
    print(f"re-uploading {len(window)} file(s) that already landed once")
    if sink is not None:
        for f in window:
            lines = f.read_text(encoding="utf-8").splitlines()
            if lines and lines[0].startswith("event_id,"):
                lines = lines[1:]
            for line in lines:
                fields = next(csv.reader([line]), [])
                sink.send(key=fields[2] if len(fields) > 2 else "",
                          line=line, batch_file=f.name)
            sink.flush()
            print(f"  {f.name}  ->  topic {sink.topic} ({len(lines)} messages)")
            time.sleep(0.4)
        return len(window)
    for i, f in enumerate(window, 1):
        name = (f"events_{base + i:06d}_"
                f"{dt.datetime.now().strftime('%Y%m%dT%H%M%S')}.csv")
        tmp = out / f".{name}.partial"
        shutil.copyfile(f, tmp)
        tmp.rename(out / name)
        print(f"  {f.name}  ->  {name}")
        time.sleep(0.4)
    return len(window)


# --------------------------------------------------------------------- main
def main() -> int:
    ap = argparse.ArgumentParser(
        description="Kloud Kart shopper-event feed simulator.",
        epilog="Run as shipped. Your cohort name is the seed: same cohort, same feed.")
    ap.add_argument("--cohort", help="your cohort name, as given to you. Seeds the feed.")
    ap.add_argument("--out", type=Path, default=Path("./landing"),
                    help="folder to drop micro-batches into (default ./landing)")
    ap.add_argument("--minutes", type=float, default=20.0,
                    help="how long to run (default 20)")
    ap.add_argument("--interval", type=float, default=3.0,
                    help="seconds between batches (default 3)")
    ap.add_argument("--flash-sale", action="store_true",
                    help="roughly double the traffic, as a promotion does")
    ap.add_argument("--no-wait", action="store_true",
                    help="do not sleep between batches; for load work. This "
                         "produces a very large number of rows very quickly -- "
                         "pair it with --max-batches")
    ap.add_argument("--max-batches", type=int, default=0,
                    help="stop after this many files (0 = no limit)")
    ap.add_argument("--rate", type=float, default=0,
                    help="target events per second, for load tests. Paces "
                         "batches to hit it and replaces --interval "
                         "(default 0 = off)")
    ap.add_argument("--sink", choices=["folder", "kafka"], default="folder",
                    help="where batches go: files in --out (default) or "
                         "messages on a Kafka-API topic")
    ap.add_argument("--bootstrap", default="localhost:19092",
                    help="Kafka bootstrap servers, for --sink kafka "
                         "(default localhost:19092)")
    ap.add_argument("--topic", default="shopper-events",
                    help="topic, for --sink kafka (default shopper-events)")
    ap.add_argument("--replay", type=Path,
                    help="re-upload files that already landed once, from this folder")
    ap.add_argument("--emit-truth", type=Path,
                    help=argparse.SUPPRESS)      # instructor use
    args = ap.parse_args()

    if args.rate < 0:
        ap.error("--rate must be positive")
    if args.rate and args.no_wait:
        ap.error("use --rate or --no-wait, not both")

    sink = None
    if args.sink == "kafka":
        sink = KafkaSink(args.bootstrap, args.topic)
    else:
        args.out.mkdir(parents=True, exist_ok=True)

    if args.replay:
        n = replay(args.replay, args.out, sink)
        if sink is not None:
            sink.close()
        return 0 if n else 1

    if not args.cohort:
        ap.error("--cohort is required (or use --replay). Ask your instructor "
                 "which cohort to run under.")

    signal.signal(signal.SIGINT, stop)
    feed = Feed(args.cohort, args.out, args.flash_sale, sink)
    deadline = time.time() + args.minutes * 60

    print(f"cohort   : {args.cohort}")
    if sink is None:
        print(f"landing  : {args.out.resolve()}")
    else:
        print(f"topic    : {args.topic} on {args.bootstrap}")
    if args.rate:
        print(f"duration : {args.minutes:g} min, paced to ~{args.rate:g} "
              "events/s" + ("  [FLASH SALE]" if args.flash_sale else ""))
    else:
        print(f"duration : {args.minutes:g} min, a batch every {args.interval:g}s"
              + ("  [FLASH SALE]" if args.flash_sale else ""))
    print("Ctrl-C to stop.\n")

    if args.no_wait and not args.max_batches:
        print("warning: --no-wait with no --max-batches will write hundreds of\n"
              "         thousands of rows a minute. Ctrl-C when you have enough.\n",
              file=sys.stderr)

    batches = 0
    started = time.time()
    while RUNNING and time.time() < deadline:
        f = feed.write_batch()
        batches += 1
        if not args.rate:
            print(f"  {f.name}  ({feed.truth[-1]['rows']} rows)")
        if args.max_batches and batches >= args.max_batches:
            break
        if args.rate:
            # sleep until the running average is back on the target rate
            ahead = feed.n_rows / args.rate - (time.time() - started)
            if ahead > 0:
                time.sleep(ahead)
            if batches % 50 == 0:
                so_far = feed.n_rows / max(time.time() - started, 1e-9)
                print(f"  {batches} batches, {feed.n_rows} rows, "
                      f"{so_far:,.0f} events/s so far")
        else:
            time.sleep(0.02 if args.no_wait else args.interval)

    if sink is not None:
        sink.close()
    if args.rate:
        elapsed = max(time.time() - started, 1e-9)
        print(f"\nachieved {feed.n_rows / elapsed:,.0f} events/s against a "
              f"target of {args.rate:g}, over {elapsed:,.1f}s. Well short of "
              "the target means the generator itself is the bottleneck.")

    print(f"\n{batches} file(s), {feed.n_rows} row(s) written.")
    print("Row counts are per file as written. What reaches your tables is your "
          "problem to account for.")

    if args.emit_truth:
        args.emit_truth.write_text(json.dumps(
            {"cohort": args.cohort, "batches": batches, "rows": feed.n_rows,
             "files": feed.truth}, indent=2))
        print(f"truth manifest -> {args.emit_truth}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
