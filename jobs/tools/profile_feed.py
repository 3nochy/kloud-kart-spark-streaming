"""Profile the landed shopper-event feed and reconcile every row.

Reads every CSV in the landing folder with the standard library only, so the
figures in data_findings.md come from a check that shares no code with the
streaming job. Each row is given exactly one outcome, in the same order of
rules the job applies, so the outcome counts add up to the rows in the files.

    docker compose exec spark python3 /opt/kloudkart/jobs/tools/profile_feed.py \
        --landing /opt/kloudkart/landing --through-sequence 401 \
        > evidence/feed_profile_cohort_1.txt

--through-sequence limits the profile to one run's files when later runs have
landed in the same folder: the normal run wrote sequences 2 to 401.
"""

import argparse
import csv
import re
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

FEED_COLUMNS = [
    "event_id", "event_time", "session_id", "customer_id", "product_id", "category",
    "event_type", "quantity", "unit_price", "currency", "device", "city",
]
FILE_NAME = re.compile(r"events_(\d{6})_(\d{8}T\d{6})\.csv")

# Every spelling seen in the feed, mapped to the three events Nana counts.
# checkout is a purchase: see data_findings.md, "checkout is a purchase".
EVENT_TYPES = {
    "view": "view", "product_view": "view", "page_view": "view",
    "add_to_cart": "cart_add", "cart_add": "cart_add", "addtocart": "cart_add",
    "purchase": "purchase", "checkout": "purchase",
}
CATEGORY_SPELLINGS = {"phones & accessories": "phones and accessories"}
# Quantity and price only mean something once a shopper commits to an item.
PRICED_EVENTS = {"cart_add", "purchase"}
PRICE_PATTERN = re.compile(r"\d+\.\d{2}")
PESEWA_PATTERN = re.compile(r"\d+")
PESEWAS_PER_CEDI = 100
# File names carry the write time cut to the whole second, so an event up to
# this many seconds after its file's name was still on time.
FILE_TIME_ROUNDING_SECONDS = 2
# Lateness bands, in seconds, for the file-time minus event-time histogram.
LATENESS_BANDS = [(30, "0-30 s"), (120, "31 s-2 min"), (600, "2-10 min"),
                  (1800, "10-30 min"), (3600, "30-60 min"), (86400, "1-24 h")]


def parse_event_time(value):
    """Return the event time as naive UTC, or None when no format fits."""
    if re.fullmatch(r"\d{13}", value):
        return datetime.fromtimestamp(int(value) / 1000, timezone.utc).replace(tzinfo=None)
    formats = {"/": "%d/%m/%Y %H:%M", " ": "%Y-%m-%d %H:%M:%S"}
    try:
        if "T" in value:
            stamp = datetime.fromisoformat(value)
            return stamp.astimezone(timezone.utc).replace(tzinfo=None)
        separator = "/" if "/" in value else " "
        return datetime.strptime(value, formats[separator])
    except ValueError:
        return None


def time_format(value):
    """Name the shape of an event_time value, digits masked; unreadable values in full."""
    if parse_event_time(value) is None:
        return f"unreadable: {value!r}"
    return re.sub(r"\d", "9", value)


def read_rows(landing, through_sequence):
    """Yield (file name, sequence, file time, header columns or None, row) for every row."""
    for path in sorted(landing.glob("events_*.csv")):
        sequence, written = FILE_NAME.fullmatch(path.name).groups()
        if int(sequence) > through_sequence:
            continue
        file_time = datetime.strptime(written, "%Y%m%dT%H%M%S")
        with path.open(newline="", encoding="utf-8") as handle:
            lines = list(csv.reader(handle))
        header = lines[0] if lines and lines[0][:1] == ["event_id"] else None
        for row in lines[1:] if header else lines:
            yield path.name, int(sequence), file_time, header, row


def file_encoding_checks(paths):
    """Count files that are empty, start with a byte-order mark, or use CRLF line ends."""
    checks = Counter()
    for path in paths:
        content = path.read_bytes()
        checks["empty"] += not content
        checks["byte-order mark"] += content.startswith(b"\xef\xbb\xbf")
        checks["CRLF line endings"] += b"\r\n" in content
    return checks


def infer_catalog(rows):
    """Majority category and GHS price per product, from rows that parse cleanly."""
    categories, prices = defaultdict(Counter), defaultdict(Counter)
    for record in rows:
        categories[record["product_id"]][normal_category(record["category"])] += 1
        if record["currency"] == "GHS" and PRICE_PATTERN.fullmatch(record["unit_price"]):
            prices[record["product_id"]][record["unit_price"]] += 1
    catalog = {}
    for product, counts in categories.items():
        category, votes = counts.most_common(1)[0]
        # A real product is seen hundreds of times with one dominant category;
        # ids seen a handful of times are noise, not catalog entries.
        if votes >= 100 and prices[product]:
            catalog[product] = (category, prices[product].most_common(1)[0][0])
    return catalog


def normal_category(value):
    lowered = value.strip().lower()
    return CATEGORY_SPELLINGS.get(lowered, lowered)


def unit_price_ghs(record):
    """Price in cedis as text, or None when the value is not a usable price."""
    price, currency = record["unit_price"], record["currency"]
    if currency == "GHS" and PRICE_PATTERN.fullmatch(price):
        return price
    if currency == "GHp" and PESEWA_PATTERN.fullmatch(price):
        return f"{int(price) / PESEWAS_PER_CEDI:.2f}"
    return None


def outcome(record, catalog):
    """The first rule a row fails, in the job's order, or how it is accepted."""
    if record["_width"] != len(record["_columns"]):
        return "quarantine: wrong number of columns"
    if not record["event_id"]:
        return "quarantine: event_id blank"
    if parse_event_time(record["event_time"]) is None:
        return "quarantine: event_time unreadable"
    event = EVENT_TYPES.get(record["event_type"].lower())
    if event is None:
        return "quarantine: event_type unknown"
    if record["product_id"] not in catalog:
        return "quarantine: product_id not in catalog"
    if event in PRICED_EVENTS:
        if not record["quantity"].isdigit() or int(record["quantity"]) < 1:
            return "quarantine: quantity not positive on cart or purchase"
        if unit_price_ghs(record) is None:
            return "quarantine: unit_price unusable on cart or purchase"
    return f"accepted: {event}"


def header_kind(header):
    if header is None:
        return "no header"
    extra = header[len(FEED_COLUMNS):]
    return "extra columns: " + ",".join(extra) if extra else "standard header"


def is_purchase(record):
    return EVENT_TYPES.get(record["event_type"].lower()) == "purchase"


def row_problems(record, catalog):
    """Every problem a full-width row has, including ones the job repairs."""
    found = []
    if parse_event_time(record["event_time"]) is None:
        found.append("event_time unreadable")
    elif not re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d", record["event_time"]):
        found.append("event_time in a non-standard format (readable)")
    if record["event_type"] not in ("view", "add_to_cart", "purchase"):
        found.append("event_type spelled another way")
    if record["product_id"] not in catalog:
        found.append("product_id blank or not in catalog")
    elif normal_category(record["category"]) != catalog[record["product_id"]][0]:
        found.append("category contradicts the product's category")
    if record["category"] not in ("Phones and Accessories", "Groceries", "Appliances", "Fashion"):
        found.append("category spelled another way")
    if not record["quantity"].isdigit() or int(record["quantity"]) < 1:
        found.append("quantity zero or negative")
    if record["currency"] == "GHp":
        found.append("price in pesewas (currency GHp)")
    if unit_price_ghs(record) is None:
        found.append("unit_price unusable")
    if not record["session_id"]:
        found.append("session_id blank")
    if not record["customer_id"]:
        found.append("customer_id blank (guest)")
    if "," in record["city"]:
        found.append("city carries a region suffix")
    return found


def lateness_band(seconds):
    if seconds < -FILE_TIME_ROUNDING_SECONDS:
        return "event after its file"
    for limit, label in LATENESS_BANDS:
        if seconds <= limit:
            return label
    return "over 24 h"


def print_counter(title, counter):
    print(f"\n{title}")
    for key, count in sorted(counter.items(), key=lambda item: (-item[1], str(item[0]))):
        print(f"  {count:>7,}  {key}")


def profile(landing, through_sequence):
    records, file_headers, sequences = [], {}, set()
    for name, sequence, file_time, header, row in read_rows(landing, through_sequence):
        columns = header or FEED_COLUMNS
        record = dict(zip(columns, row))
        record.update(_file=name, _seq=sequence, _file_time=file_time,
                      _columns=columns, _width=len(row))
        for column in FEED_COLUMNS:
            record.setdefault(column, "")
        records.append(record)
        sequences.add(sequence)
        file_headers[name] = header

    full_width = [r for r in records if r["_width"] == len(r["_columns"])]
    catalog = infer_catalog(full_width)

    print(f"Landing folder: {landing}, files up to sequence {through_sequence}")
    print(f"Files: {len(file_headers):,}  sequence {min(sequences)}-{max(sequences)}, "
          f"missing {sorted(set(range(min(sequences), max(sequences) + 1)) - sequences)}")
    print_counter("Files by header", Counter(header_kind(h) for h in file_headers.values()))
    print_counter("Files by encoding check", file_encoding_checks(
        landing / name for name in file_headers))

    print(f"\nRows in files (header lines excluded): {len(records):,}")
    print_counter("Row width (columns)", Counter(r["_width"] for r in records))

    outcomes, purchase_outcomes = Counter(), Counter()
    for r in records:
        outcomes[outcome(r, catalog)] += 1
        purchase_outcomes[outcome(r, catalog)] += is_purchase(r)
    print("\nOutcome per row (each row counted once, rules in job order)")
    print(f"  {'rows':>7}  {'purchase rows':>13}  outcome")
    for result, count in outcomes.most_common():
        print(f"  {count:>7,}  {purchase_outcomes[result]:>13,}  {result}")
    print(f"  {sum(outcomes.values()):>7,}  {sum(purchase_outcomes.values()):>13,}  total; "
          f"equals rows in files: {sum(outcomes.values()) == len(records)}")

    accepted = [r for r in records if outcome(r, catalog).startswith("accepted")]
    distinct = {tuple(r[c] for c in FEED_COLUMNS) for r in accepted}
    print(f"\nAccepted rows: {len(accepted):,}; identical copies among them: "
          f"{len(accepted) - len(distinct):,}; distinct accepted events: {len(distinct):,}")
    by_event = Counter(EVENT_TYPES[row[FEED_COLUMNS.index("event_type")].lower()]
                       for row in distinct)
    print_counter("Distinct accepted events by event", by_event)

    problems, purchase_problems = Counter(), Counter()
    for r in full_width:
        found = row_problems(r, catalog)
        problems.update(found)
        if is_purchase(r):
            purchase_problems.update(found)
    print("\nProblems per column (a row can have several; full-width rows only)")
    print(f"  {'rows':>7}  {'purchase rows':>13}  problem")
    for problem, count in problems.most_common():
        print(f"  {count:>7,}  {purchase_problems[problem]:>13,}  {problem}")

    print_counter("event_time formats", Counter(time_format(r["event_time"]) for r in full_width))
    print_counter("event_type spellings -> event", Counter(
        f"{r['event_type']} -> {EVENT_TYPES.get(r['event_type'].lower(), 'unknown')}"
        for r in full_width))
    print_counter("category spellings", Counter(repr(r["category"]) for r in full_width))
    print_counter("unit_price that is not a plain price, with event", Counter(
        f"{r['unit_price']!r} {r['currency']} on {EVENT_TYPES.get(r['event_type'].lower())}"
        for r in full_width if unit_price_ghs(r) is None))
    print_counter("quantity below 1, with event", Counter(
        f"{r['quantity']} on {EVENT_TYPES.get(r['event_type'].lower())}"
        for r in full_width if not r["quantity"].isdigit() or int(r["quantity"]) < 1))

    pesewa_rows = [r for r in full_width if r["currency"] == "GHp" and r["product_id"] in catalog
                   and PESEWA_PATTERN.fullmatch(r["unit_price"])]
    matches = sum(unit_price_ghs(r) == catalog[r["product_id"]][1] for r in pesewa_rows)
    print(f"\nPesewa prices equal to the product's cedi price x 100: {matches:,} of "
          f"{len(pesewa_rows):,}")
    distinct_rows = {tuple(r[c] for c in FEED_COLUMNS): r for r in accepted}.values()
    priced = [r for r in distinct_rows if is_purchase(r)]
    revenue = sum(int(r["quantity"]) * float(unit_price_ghs(r)) for r in priced)
    misread = sum(int(r["quantity"]) * float(r["unit_price"]) for r in priced
                  if r["currency"] == "GHp")
    pesewa_cedis = sum(int(r["quantity"]) * float(unit_price_ghs(r)) for r in priced
                       if r["currency"] == "GHp")
    print(f"Distinct accepted purchases: revenue GHS {revenue:,.2f}; the pesewa rows among them, "
          f"GHS {pesewa_cedis:,.2f}, would read as GHS {misread:,.2f} taken as cedis")

    # checkout is kept apart from purchase here, to test whether it is one.
    pairs = defaultdict(set)
    for r in full_width:
        spelling = r["event_type"].lower()
        step = "checkout" if spelling == "checkout" else EVENT_TYPES.get(spelling)
        pairs[(r["session_id"], r["product_id"])].add(step)
    checkout = [steps for steps in pairs.values() if "checkout" in steps]
    purchase = [steps for steps in pairs.values() if "purchase" in steps]
    print(f"\nSession and product pairs with a checkout: {len(checkout):,}; "
          f"also a purchase: {sum('purchase' in s for s in checkout):,}; "
          f"also a cart add: {sum('cart_add' in s for s in checkout):,}")
    print(f"Session and product pairs with a purchase: {len(purchase):,}; "
          f"also a cart add: {sum('cart_add' in s for s in purchase):,}")

    by_id = defaultdict(list)
    for r in records:
        by_id[r["event_id"]].append(r)
    repeated = [group for group in by_id.values() if len(group) > 1]
    identical = [g for g in repeated if len({tuple(r[c] for c in FEED_COLUMNS) for r in g}) == 1]
    collisions = [g for g in repeated if g not in identical]
    one_file = all(len({r["_file"] for r in g}) == 1 for g in identical)
    print(f"\nDistinct event_id: {len(by_id):,}; repeated: {len(repeated):,}")
    print(f"  identical copies: {len(identical):,} groups, {sum(len(g) - 1 for g in identical):,} "
          f"extra rows, all in one file: {one_file}")
    print(f"  same id, different event: {len(collisions):,} groups, "
          f"{sum(len(g) for g in collisions):,} rows, "
          f"{sum(is_purchase(r) for g in collisions for r in g):,} of them purchases")
    print(f"  purchase rows among the identical extra copies: "
          f"{sum(is_purchase(r) for g in identical for r in g[1:]):,}")

    lateness, late_purchases = Counter(), Counter()
    for r in full_width:
        event_time = parse_event_time(r["event_time"])
        if event_time is not None:
            band = lateness_band((r["_file_time"] - event_time).total_seconds())
            lateness[band] += 1
            late_purchases[band] += is_purchase(r)
    print("\nLateness: file time minus event time (readable event_time rows; "
          f"up to {FILE_TIME_ROUNDING_SECONDS} s after the file counts as on time)")
    print(f"  {'rows':>7}  {'purchase rows':>13}  band")
    for _, label in LATENESS_BANDS + [(None, "over 24 h"), (None, "event after its file")]:
        print(f"  {lateness[label]:>7,}  {late_purchases[label]:>13,}  {label}")

    products = Counter(r["product_id"] for r in full_width)
    print_counter("product_id outside the catalog, by shape", Counter(
        "<blank>" if not product else f"{len(product)} digits, seen {count} time(s)"
        for product, count in products.items() if product not in catalog
        for _ in range(count)))
    plain = [r for r in full_width if r["product_id"] in catalog and r["currency"] == "GHS"
             and PRICE_PATTERN.fullmatch(r["unit_price"])]
    matching = sum(r["unit_price"] == catalog[r["product_id"]][1] for r in plain)
    print(f"\nPlain cedi prices equal to their product's price: {matching:,} of {len(plain):,}")
    print_counter("ISO event_time offsets", Counter(
        r["event_time"][19:] for r in full_width if "T" in r["event_time"]))
    print_counter("device", Counter(r["device"] for r in full_width))
    print_counter("city before any comma", Counter(r["city"].split(",")[0] for r in full_width))
    print_counter("ab_variant, in files that carry it", Counter(
        repr(r["ab_variant"]) for r in full_width if "ab_variant" in r["_columns"]))

    print("\nCatalog inferred from the feed (product: category, GHS price, rows)")
    for product in sorted(catalog):
        print(f"  {product}: {catalog[product][0]}, {catalog[product][1]}, "
              f"{products[product]:,}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--landing", type=Path, required=True, help="folder of events_*.csv")
    parser.add_argument("--through-sequence", type=int, required=True,
                        help="profile only files whose sequence number is at most this")
    args = parser.parse_args()
    if not args.landing.is_dir():
        parser.error(f"{args.landing} is not a folder")
    profile(args.landing, args.through_sequence)


if __name__ == "__main__":
    main()
