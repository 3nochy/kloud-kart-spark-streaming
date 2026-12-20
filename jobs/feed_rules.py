"""Turn raw lines from the landing folder into checked shopper events.

The rules, and the order they are applied in, are the ones data_findings.md
reconciles: a row gets the reason of the first rule it fails, or none when it
is accepted. Everything is a built-in Spark expression, so no Python runs on
the executors.
"""

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

FEED_COLUMNS = [
    "event_id", "event_time", "session_id", "customer_id", "product_id", "category",
    "event_type", "quantity", "unit_price", "currency", "device", "city",
]
# Six files add an ab_variant column after the twelve; it is accepted but not stored.
OPTIONAL_COLUMNS = ["ab_variant"]
ACCEPTED_WIDTHS = [len(FEED_COLUMNS), len(FEED_COLUMNS) + len(OPTIONAL_COLUMNS)]
RAW_SCHEMA = ", ".join(f"{name} STRING" for name in FEED_COLUMNS + OPTIONAL_COLUMNS)
HEADER_PREFIX = "event_id,"
# The generator writes each file as a hidden .partial file and renames it when
# complete; matching only finished names means a half-written file is never read.
FEED_FILE_GLOB = "events_*.csv"

# Every spelling seen in the feed (data_findings.md, F-01). checkout is a purchase.
EVENT_TYPES = {
    "view": "view", "product_view": "view", "page_view": "view",
    "add_to_cart": "cart_add", "cart_add": "cart_add", "addtocart": "cart_add",
    "purchase": "purchase", "checkout": "purchase",
}
# Quantity and price only matter once a shopper commits to an item.
PRICED_EVENTS = ["cart_add", "purchase"]
PESEWAS_PER_CEDI = 100

REASON_WIDTH = "wrong number of columns"
REASON_EVENT_ID = "event_id blank"
REASON_EVENT_TIME = "event_time unreadable"
REASON_EVENT_TYPE = "event_type unknown"
REASON_PRODUCT = "product_id not in catalog"
REASON_QUANTITY = "quantity not positive on cart or purchase"
REASON_PRICE = "unit_price unusable on cart or purchase"

EVENT_COLUMNS = [
    "event_key", "event_id", "event_time", "session_id", "customer_id", "product_id",
    "category", "feed_category", "event_type", "quantity", "unit_price_ghs", "device", "city",
    "source_file",
]
QUARANTINE_COLUMNS = ["quarantine_key", "raw_line", "reason", "source_file"]


def read_feed_lines(spark: SparkSession, landing_dir: str) -> DataFrame:
    """Stream every line of every finished feed file, with the file's name and landing time."""
    return (
        spark.readStream.format("text")
        .option("pathGlobFilter", FEED_FILE_GLOB)
        .load(landing_dir)
        .select(
            # Files end lines with CRLF; drop a stray carriage return if one survives.
            F.regexp_replace("value", r"\r$", "").alias("raw_line"),
            F.col("_metadata.file_name").alias("source_file"),
            F.col("_metadata.file_modification_time").alias("file_landed_at"),
        )
    )


def read_topic_lines(spark: SparkSession, bootstrap: str, topic: str) -> DataFrame:
    """Stream every message on the topic as the same columns read_feed_lines gives.

    Each message is one feed row with no line ending, and no header is published
    (event_generator.py, --sink kafka). The batch_file header names the file the row
    would have been in, so a re-sent batch keeps its rows' keys and its own record in
    ingested_files; the broker's timestamp stands in for the file's landing time.
    """
    batch_file = F.try_element_at(
        F.filter("headers", lambda header: header.key == "batch_file"), F.lit(1))
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        # A new checkpoint reads the topic from its first message, as a new folder
        # checkpoint reads every file already landed.
        .option("startingOffsets", "earliest")
        .option("includeHeaders", "true")
        .load()
        .select(
            F.col("value").cast("string").alias("raw_line"),
            # ingested_files needs a name; a message without the header gets its partition's
            F.coalesce(F.decode(batch_file.value, "UTF-8"),
                       F.concat(F.lit("no-batch-file-partition-"), F.col("partition")))
            .alias("source_file"),
            F.col("timestamp").alias("file_landed_at"),
        )
    )


def field_count(line: Column) -> Column:
    """Number of CSV fields, ignoring commas inside quotes such as "Accra, Greater Accra"."""
    return F.size(F.split(F.regexp_replace(line, r'"[^"]*"', ""), ",", -1))


def parse_event_time(value: Column) -> Column:
    """Read the four formats the feed uses (F-04) as UTC; anything else is null."""
    return (
        F.when(value.rlike(r"^\d{13}$"), F.timestamp_millis(value.cast("bigint")))
        .when(value.rlike(r"^\d{4}-\d{2}-\d{2}T"),
              F.try_to_timestamp(value, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")))
        # Day first: the feed writes the 19th of December as 19/12.
        .when(value.contains("/"), F.try_to_timestamp(value, F.lit("dd/MM/yyyy HH:mm")))
        .otherwise(F.try_to_timestamp(value, F.lit("yyyy-MM-dd HH:mm:ss")))
    )


def unit_price_ghs(price: Column, currency: Column) -> Column:
    """Price in cedis; pesewa prices are divided by 100 (F-03), anything else is null."""
    cedis = F.when(
        (currency == "GHS") & price.rlike(r"^\d+\.\d{2}$"), price.try_cast("decimal(12,2)"))
    pesewas = F.when(
        (currency == "GHp") & price.rlike(r"^\d+$"),
        (price.try_cast("decimal(14,0)") / PESEWAS_PER_CEDI).cast("decimal(12,2)"))
    return F.coalesce(cedis, pesewas)


def quarantine_reason() -> Column:
    """The first rule a row fails, in the order data_findings.md reconciles, or null."""
    committed = F.col("event_type").isin(PRICED_EVENTS)
    return (
        F.when(~F.col("width").isin(ACCEPTED_WIDTHS), REASON_WIDTH)
        .when(F.col("event_id").isNull(), REASON_EVENT_ID)
        .when(F.col("event_time").isNull(), REASON_EVENT_TIME)
        .when(F.col("event_type").isNull(), REASON_EVENT_TYPE)
        .when(F.col("category").isNull(), REASON_PRODUCT)
        .when(committed & ~F.coalesce(F.col("quantity") >= 1, F.lit(False)), REASON_QUANTITY)
        .when(committed & F.col("unit_price_ghs").isNull(), REASON_PRICE)
    )


def event_key() -> Column:
    """SHA-256 of the event's ID and cleaned content.

    An identical copy, or the same row in a re-uploaded file, gets the same key;
    two different events that share an event_id do not (F-05). Formatting
    is cleaned first, so a copy sent with a different time format still matches.
    """
    parts = [
        F.col("event_id"),
        F.date_format("event_time", "yyyy-MM-dd'T'HH:mm:ss"),
        F.col("session_id"), F.col("customer_id"), F.col("product_id"), F.col("event_type"),
        F.col("quantity").cast("string"), F.col("unit_price_ghs").cast("string"),
    ]
    return F.sha2(F.concat_ws("|", *[F.coalesce(part, F.lit("")) for part in parts]), 256)


def clean_feed(lines: DataFrame, catalog: DataFrame) -> DataFrame:
    """Parse and check every line; header lines are flagged, not dropped, so files are counted."""
    event_types = F.create_map(*[F.lit(text) for pair in EVENT_TYPES.items() for text in pair])
    raw = F.from_csv("raw_line", RAW_SCHEMA)
    parsed = (
        lines
        .withColumn("is_header", F.col("raw_line").startswith(HEADER_PREFIX))
        .withColumn("width", field_count(F.col("raw_line")))
        .withColumn("raw", raw)
        .select(
            "raw_line", "source_file", "file_landed_at", "is_header", "width",
            F.col("raw.event_id").alias("event_id"),
            parse_event_time(F.col("raw.event_time")).alias("event_time"),
            "raw.session_id", "raw.customer_id", "raw.product_id",
            F.col("raw.category").alias("feed_category"),
            event_types[F.lower(F.trim("raw.event_type"))].alias("event_type"),
            F.col("raw.quantity").try_cast("int").alias("quantity"),
            unit_price_ghs(F.col("raw.unit_price"), F.col("raw.currency")).alias("unit_price_ghs"),
            "raw.device",
            # "Takoradi, Greater Accra" carries a wrong region; keep the city (F-13).
            F.trim(F.split("raw.city", ",")[0]).alias("city"),
        )
    )
    # The product decides the category (F-12); an unknown product finds no match.
    with_category = parsed.join(F.broadcast(catalog), "product_id", "left")
    return (
        with_category
        .withColumn("reason", F.when(~F.col("is_header"), quarantine_reason()))
        .withColumn("event_key", event_key())
        .withColumn("quarantine_key", F.sha2("raw_line", 256))
    )


def accepted_events(cleaned: DataFrame) -> DataFrame:
    return cleaned.filter(~F.col("is_header") & F.col("reason").isNull())


def quarantined_rows(cleaned: DataFrame) -> DataFrame:
    return cleaned.filter(F.col("reason").isNotNull())
