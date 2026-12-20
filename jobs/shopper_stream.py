"""Kloud Kart's live shopper-event job.

Runs two streaming queries over the landing folder, or with FEED_SOURCE=kafka over
the shopper-events topic, until stopped:

  events      every line checked; new events, quarantined rows and one record
              per file written to PostgreSQL in one transaction per batch.
  scoreboard  views, cart adds and purchases per category and minute, written
              as running totals to category_scoreboard.

Each query has its own checkpoint, so a change that breaks the scoreboard's
saved state (incident drill 2) leaves the events query's position untouched.

    docker compose exec spark spark-submit /opt/kloudkart/jobs/shopper_stream.py

The topic version writes the same tables in the database's topic schema here, to keep
its proof apart from the folder's (decisions/ADR-006-queue-swap.md):

    docker compose exec -e FEED_SOURCE=kafka -e PGOPTIONS="-c search_path=topic" \
        spark spark-submit /opt/kloudkart/jobs/shopper_stream.py
"""

import logging
import os
from functools import partial
from pathlib import Path

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from feed_rules import accepted_events, clean_feed, read_feed_lines, read_topic_lines
from postgres_sink import (
    FOLDER_FILE_RECORD, TOPIC_FILE_RECORD, load_catalog, record_progress, write_event_batch,
    write_scoreboard_batch,
)

LOG = logging.getLogger("kloudkart.shopper_stream")

# A file is picked up at the next trigger, so the trigger interval is the
# largest part of landed-to-queryable time; 5 s leaves room inside 30 s for
# the batch itself (latency_report.md).
EVENTS_TRIGGER = "5 seconds"
# Nana asked for a scoreboard that updates about every minute; 30 s keeps
# every minute's counts no more than one trigger behind.
SCOREBOARD_TRIGGER = "30 seconds"
SCOREBOARD_WINDOW = "1 minute"
# How long the scoreboard waits for late events before it stops updating a
# minute. The feed's late events run to about 25 minutes, then jump to hours
# (data_findings.md, F-06); see the late-data ADR.
LATE_EVENT_ALLOWANCE = "30 minutes"
# The scoreboard's query name, checkpoint folder and table. A change to how the
# scoreboard is counted that its saved state cannot absorb (incident drill 2)
# ships under new names, so the new version rebuilds from the landed files
# beside the old one instead of over it (runbook.md, "Drill 2").
SCOREBOARD_QUERY = "scoreboard"
SCOREBOARD_TABLE = "category_scoreboard"
# Where the feed comes from: the landing folder, or with FEED_SOURCE=kafka the topic
# (decisions/ADR-006-queue-swap.md). The topic version keeps its checkpoints in their
# own folder, so the two never read each other's position.
TOPIC_CHECKPOINT_FOLDER = "topic"
DEFAULT_TOPIC = "shopper-events"
# Local mode on the two cores the container is given: one shuffle partition
# per core, instead of Spark's 200, keeps each small batch quick.
SHUFFLE_PARTITIONS = 2


class ProgressRecorder(StreamingQueryListener):
    """Store each finished batch's progress report in stream_progress."""

    def onQueryStarted(self, event) -> None:
        LOG.info("query %s started (run %s)", event.name, event.runId)

    def onQueryProgress(self, event) -> None:
        progress = event.progress
        try:
            record_progress(progress.name, progress.batchId, progress.timestamp,
                            progress.eventTime.get("watermark"), progress.numInputRows,
                            progress.durationMs.get("triggerExecution", 0))
        except psycopg.Error:
            # record_progress has already retried for 2 minutes. Losing a record must
            # not stop events loading; reconcile.py reports the files of a scoreboard
            # batch with no record, so the gap is seen rather than hidden.
            LOG.warning("could not record progress of %s batch %d",
                        progress.name, progress.batchId, exc_info=True)

    def onQueryIdle(self, event) -> None:
        """Nothing to record when no new file has landed."""

    def onQueryTerminated(self, event) -> None:
        LOG.info("query %s terminated: %s", event.id, event.exception or "stopped")


def category_counts(accepted: DataFrame) -> DataFrame:
    """Running views, cart adds and purchases per category and minute, each event once."""
    return (
        accepted
        .withWatermark("event_time", LATE_EVENT_ALLOWANCE)
        # A copy that arrives within the allowance is dropped here; one that
        # arrives later falls outside the watermark and is never counted.
        .dropDuplicatesWithinWatermark(["event_key"])
        .groupBy(F.window("event_time", SCOREBOARD_WINDOW), "category")
        .agg(
            F.count_if(F.col("event_type") == "view").alias("views"),
            F.count_if(F.col("event_type") == "cart_add").alias("cart_adds"),
            F.count_if(F.col("event_type") == "purchase").alias("purchases"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "category", "views", "cart_adds", "purchases",
        )
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    # The Python-to-JVM bridge logs every callback at INFO, which buries the batch lines.
    logging.getLogger("py4j").setLevel(logging.WARNING)
    source = os.environ.get("FEED_SOURCE", "folder")
    if source not in ("folder", "kafka"):
        raise SystemExit(f"FEED_SOURCE must be folder or kafka, not {source!r}")
    checkpoints = Path(os.environ["CHECKPOINT_DIR"])

    spark = (
        SparkSession.builder.appName("kloudkart-shopper-stream")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)
        .config("spark.log.level", "WARN")
        .getOrCreate()
    )

    spark.streams.addListener(ProgressRecorder())
    catalog = spark.createDataFrame(load_catalog(), "product_id STRING, category STRING")
    if source == "kafka":
        reading = os.environ.get("KAFKA_TOPIC", DEFAULT_TOPIC)
        lines = read_topic_lines(spark, os.environ["KAFKA_BOOTSTRAP"], reading)
        checkpoints = checkpoints / TOPIC_CHECKPOINT_FOLDER
        file_record = TOPIC_FILE_RECORD
    else:
        reading = os.environ["LANDING_DIR"]
        lines = read_feed_lines(spark, reading)
        file_record = FOLDER_FILE_RECORD
    cleaned = clean_feed(lines, catalog)

    events = (
        cleaned.writeStream.queryName("events")
        .foreachBatch(partial(write_event_batch, file_record=file_record))
        .option("checkpointLocation", str(checkpoints / "events"))
        .trigger(processingTime=EVENTS_TRIGGER)
        .start()
    )
    scoreboard = (
        category_counts(accepted_events(cleaned)).writeStream.queryName(SCOREBOARD_QUERY)
        .outputMode("update")
        .foreachBatch(partial(write_scoreboard_batch, table=SCOREBOARD_TABLE))
        .option("checkpointLocation", str(checkpoints / SCOREBOARD_QUERY))
        .trigger(processingTime=SCOREBOARD_TRIGGER)
        .start()
    )
    LOG.info("started: events query %s, scoreboard query %s, reading %s",
             events.id, scoreboard.id, reading)
    # If either query fails, stop the job so the failure is seen and both
    # restart together from their checkpoints (runbook.md).
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
