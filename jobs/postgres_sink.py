"""Write each micro-batch to PostgreSQL in one transaction.

Connection details come from the standard libpq variables (PGHOST, PGPORT,
PGDATABASE, PGUSER, PGPASSWORD) that docker-compose.yml passes in from .env;
nothing here reads, stores or logs the password.

Every write is safe to repeat. Spark replays a micro-batch whose commit it did
not record, for example after the job is killed mid-batch, and a re-uploaded
file carries rows already stored. Raw events and quarantined rows are inserted
with ON CONFLICT DO NOTHING on their content keys; scoreboard rows replace a
minute's counts with Spark's running totals instead of adding to them.
"""

import logging
import time

import psycopg
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from feed_rules import EVENT_COLUMNS, QUARANTINE_COLUMNS, accepted_events, quarantined_rows

LOG = logging.getLogger("kloudkart.postgres_sink")

# A database restart or a dropped connection should not stop the job: the
# transaction is retried whole, which is safe because every write is idempotent.
# 25 attempts, 5 s apart plus each failed connection's own wait, keep trying for
# at least 2 minutes: longer than a database container takes to restart
# (evidence/database_outage.txt). The freshness alert emails meanwhile.
WRITE_ATTEMPTS = 25
RETRY_BACKOFF_SECONDS = 5
# Timestamps leave Spark as ISO text with their offset, so PostgreSQL reads them
# as UTC whatever time zone the driver's Python process runs in.
ISO_TIMESTAMP = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
TIMESTAMP_COLUMNS = {"event_time", "file_landed_at", "window_start", "window_end"}
SCOREBOARD_COLUMNS = ["window_start", "window_end", "category", "views", "cart_adds", "purchases"]
# One record per landed file. A folder file is always read whole in one batch, so
# reading it again, after a replay or a lost checkpoint, changes nothing.
FOLDER_FILE_RECORD = (
    "INSERT INTO ingested_files (source_file, file_landed_at, rows_read, batch_id) "
    "VALUES (%s, %s, %s, %s) ON CONFLICT (source_file) DO NOTHING")
# A topic batch whose messages straddle two micro-batches arrives in parts: a later
# batch adds its part's rows, while a replay of the same batch changes nothing. A
# lost topic checkpoint numbers batches from 0 again, so its recovery clears these
# records first (runbook.md, "Checkpoints: when deleting one is safe").
TOPIC_FILE_RECORD = (
    "INSERT INTO ingested_files (source_file, file_landed_at, rows_read, batch_id) "
    "VALUES (%s, %s, %s, %s) ON CONFLICT (source_file) DO UPDATE SET "
    "rows_read = ingested_files.rows_read + excluded.rows_read, "
    "batch_id = excluded.batch_id "
    "WHERE ingested_files.batch_id <> excluded.batch_id")


def load_catalog() -> list[tuple[str, str]]:
    """Product to category pairs, read once at start-up."""
    with psycopg.connect() as connection:
        return connection.execute("SELECT product_id, category FROM product_catalog").fetchall()


def rows_for_copy(frame: DataFrame, columns: list[str]) -> list[tuple]:
    selected = [
        F.date_format(name, ISO_TIMESTAMP).alias(name) if name in TIMESTAMP_COLUMNS else name
        for name in columns
    ]
    return [tuple(row) for row in frame.select(*selected).collect()]


def copy_into(cursor: psycopg.Cursor, table: str, columns: list[str], rows: list[tuple]) -> None:
    with cursor.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)


def with_retries(write, description: str) -> None:
    for attempt in range(1, WRITE_ATTEMPTS + 1):
        try:
            write()
            return
        except psycopg.OperationalError:
            if attempt == WRITE_ATTEMPTS:
                raise
            LOG.warning("%s failed (attempt %d of %d); retrying in %d s",
                        description, attempt, WRITE_ATTEMPTS, RETRY_BACKOFF_SECONDS)
            time.sleep(RETRY_BACKOFF_SECONDS)


def write_event_batch(cleaned: DataFrame, batch_id: int, file_record: str) -> None:
    """Store a batch's new events, its quarantined rows and one record per file.

    file_record is FOLDER_FILE_RECORD or TOPIC_FILE_RECORD, for where the feed comes from.
    """
    started = time.monotonic()
    cleaned.persist()
    try:
        events = rows_for_copy(accepted_events(cleaned).dropDuplicates(["event_key"]),
                               EVENT_COLUMNS)
        rejects = rows_for_copy(quarantined_rows(cleaned).dropDuplicates(["quarantine_key"]),
                                QUARANTINE_COLUMNS)
        files = rows_for_copy(
            # A file lands at one moment; a topic batch's messages each carry their own
            # broker time, so its earliest stands for the batch.
            cleaned.groupBy("source_file")
            .agg(F.min("file_landed_at").alias("file_landed_at"),
                 F.count_if(~F.col("is_header")).alias("rows_read")),
            ["source_file", "file_landed_at", "rows_read"])
    finally:
        cleaned.unpersist()
    if not files:
        return
    counts = {}

    def write() -> None:
        with psycopg.connect() as connection, connection.cursor() as cursor:
            cursor.execute("CREATE TEMP TABLE staged_events ON COMMIT DROP AS "
                           "SELECT * FROM shopper_events WITH NO DATA")
            copy_into(cursor, "staged_events", EVENT_COLUMNS, events)
            cursor.execute(f"INSERT INTO shopper_events ({', '.join(EVENT_COLUMNS)}) "
                           f"SELECT {', '.join(EVENT_COLUMNS)} FROM staged_events "
                           "ON CONFLICT (event_key) DO NOTHING")
            counts["new_events"] = cursor.rowcount
            cursor.execute("CREATE TEMP TABLE staged_rejects ON COMMIT DROP AS "
                           "SELECT * FROM quarantined_rows WITH NO DATA")
            copy_into(cursor, "staged_rejects", QUARANTINE_COLUMNS, rejects)
            cursor.execute(f"INSERT INTO quarantined_rows ({', '.join(QUARANTINE_COLUMNS)}) "
                           f"SELECT {', '.join(QUARANTINE_COLUMNS)} FROM staged_rejects "
                           "ON CONFLICT (quarantine_key) DO NOTHING")
            counts["new_rejects"] = cursor.rowcount
            # Last, so each file's loaded_at is as close as possible to the commit
            # that makes its rows visible.
            cursor.executemany(file_record, [(*row, batch_id) for row in files])

    with_retries(write, f"events batch {batch_id}")
    LOG.info("events batch %d: %d files, %d rows read, %d distinct events (%d new), "
             "%d quarantined (%d new), %.1f s",
             batch_id, len(files), sum(row[2] for row in files), len(events),
             counts["new_events"], len(rejects), counts["new_rejects"],
             time.monotonic() - started)


def write_scoreboard_batch(counts: DataFrame, batch_id: int, table: str) -> None:
    """Replace, in table, the counts of every minute and category this batch changed."""
    rows = rows_for_copy(counts, SCOREBOARD_COLUMNS)
    if not rows:
        return

    def write() -> None:
        with psycopg.connect() as connection, connection.cursor() as cursor:
            cursor.executemany(
                f"INSERT INTO {table} ({', '.join(SCOREBOARD_COLUMNS)}) "
                "VALUES (%s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (window_start, category) DO UPDATE SET "
                "views = EXCLUDED.views, cart_adds = EXCLUDED.cart_adds, "
                "purchases = EXCLUDED.purchases, updated_at = clock_timestamp()",
                rows)

    with_retries(write, f"scoreboard batch {batch_id}")
    LOG.info("scoreboard batch %d: %d minute-category rows updated", batch_id, len(rows))


def record_progress(query_name: str, batch_id: int, started_at: str, watermark: str | None,
                    input_rows: int, duration_ms: int) -> None:
    """Keep one row per batch; a batch replayed after a crash overwrites its first report.

    Retried like the batch writes: reconcile.py reads these records to know which
    scoreboard batches finished, so one lost in an outage would fail the proof.
    """

    def write() -> None:
        with psycopg.connect() as connection:
            connection.execute(
                "INSERT INTO stream_progress (query_name, batch_id, batch_started_at, "
                "watermark, input_rows, duration_ms) VALUES (%s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (query_name, batch_id) DO UPDATE SET "
                "batch_started_at = EXCLUDED.batch_started_at, watermark = EXCLUDED.watermark, "
                "input_rows = EXCLUDED.input_rows, duration_ms = EXCLUDED.duration_ms",
                (query_name, batch_id, started_at, watermark, input_rows, duration_ms))

    with_retries(write, f"progress record of {query_name} batch {batch_id}")
