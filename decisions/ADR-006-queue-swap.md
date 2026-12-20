# ADR-006: Keep the folder feed for now; the job reads a topic with one setting when the swap is worth making

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Enoch Kumi Asamoah

## Context

Nana does not need a message queue today, but she has been burned by work redone from scratch, so she wants to know what swapping the folder for a queue would really cost. The lab provides a single-node Redpanda broker that speaks the Kafka API (1 CPU, 1536 MiB). The generator can publish the same feed to a topic with `--sink kafka`: one message per row, keyed by `session_id`, the row as one CSV line, and a `batch_file` header naming the file the row would have been in.

I ran the swap for real on 2026-12-20 ([evidence/kafka_swap_proof.txt](../evidence/kafka_swap_proof.txt)), in four steps:

1. **Set up:** created `shopper-events` with 3 partitions and started the same job with `FEED_SOURCE=kafka`. It wrote the same tables, created by the same SQL files, in a separate database schema, `topic`, so the folder data used for the drills stayed untouched.
2. **Re-upload:** replayed the folder's second half onto the topic: 450 batches, 55,626 messages.
3. **Re-upload again:** replayed the same files a second time.
4. **Fresh feed:** ran 3 minutes of new feed onto the topic.

The topic then held 115,970 messages. `reconcile.py --source topic`, run on a copy of the topic made by `dump_topic.py`, found every raw event, quarantined line, batch record and scoreboard count exactly right: 59,208 distinct events.

## Decision

Keep the folder feed through the trial, and do not swap until a business need appears. The job already reads a topic with one setting, `FEED_SOURCE=kafka`, and keeps the same guarantees, so a later swap is a configuration change and a short migration, not a rebuild.

**Dated recommendation: no swap before the fashion sale.** Decide at the trial review, **by 2027-02-28**, and swap then only if one of the triggers below has appeared.

### What changed in the code, and what did not

Line counts are those of the swap's own commit, `ba8bc66`.

| Changed | Why |
|---|---|
| [jobs/feed_rules.py](../jobs/feed_rules.py): `read_topic_lines`, 29 lines added | Reads the topic and gives the same three columns as the folder reader: the row text, a batch name taken from the `batch_file` header, and a landing time taken from the broker's timestamp |
| [jobs/shopper_stream.py](../jobs/shopper_stream.py): 26 lines added, 5 changed | `FEED_SOURCE` picks the reader. The topic version keeps its checkpoints in their own folder, `checkpoints/topic`. |
| [jobs/postgres_sink.py](../jobs/postgres_sink.py): 12 lines added, 4 changed | `ingested_files` takes one row per batch name with its earliest time. A later micro-batch adds its rows to a name already recorded, and a replay of the same micro-batch adds nothing. On the topic a batch's messages carry their own times, and a re-sent batch keeps its name. |
| [spark/Dockerfile](../spark/Dockerfile): `kafka-python` added | The generator publishes with it, and `dump_topic.py` reads the topic with it, inside the container |

**Unchanged:** every row check, the event key, the raw and scoreboard writes, the late-data watermark, the scoreboard, all SQL, and the 31 tests that existed then, which still pass.

**Corrected after the lost-checkpoint test:** the per-file rule above applied to the folder too, where a file is always read whole. After a lost checkpoint, batches are numbered from 0 again, so every file would have been counted twice in `ingested_files`; raw events and the scoreboard were never affected. The rule is now the topic's alone (`TOPIC_FILE_RECORD` in [jobs/postgres_sink.py](../jobs/postgres_sink.py)); a folder file's record never changes once written (`FOLDER_FILE_RECORD`). [jobs/tests/test_file_records.py](../jobs/tests/test_file_records.py) checks both, and both lost-checkpoint runs below reconciled exactly.

The folder job's behaviour is unchanged too: re-sent files arrive under new names, so the new update path never triggers there. The folder reconciliation matched exactly over the 900 files loaded before the change ([evidence/reconcile_folder_before_swap.txt](../evidence/reconcile_folder_before_swap.txt)). It also matched after a 2-minute feed of 40 files through the changed code (940 files, [evidence/reconcile_folder_after_swap.txt](../evidence/reconcile_folder_after_swap.txt)).

### Position in the stream

The job's position is recorded **only in Spark's checkpoint**: each micro-batch's entry in `checkpoints/topic/<query>/offsets` lists the offset it read up to, per partition. Spark's Kafka source commits nothing to the broker; while the job ran, `rpk group list` showed no consumer group at all. That matters in four ways:

- **On restart,** the job resumes from its checkpoint offsets exactly, as it does with files: nothing is read twice or skipped.
- **If the checkpoint is lost,** the job starts again from the earliest message the broker still holds (`startingOffsets` = `earliest`). Raw events stay duplicate-safe because of their keys, and the scoreboard is rebuilt from the messages still kept (see retention). Its batches are numbered from 0 again, so the topic's per-file and per-batch records must be cleared before the restart ([runbook.md](../runbook.md), "Checkpoints: when deleting one is safe"). Tested: all 115,970 messages were read again in one 26-second batch, with 0 new events, and the reconciliation matched exactly ([evidence/lost_checkpoint_topic.txt](../evidence/lost_checkpoint_topic.txt)). The rebuilt scoreboard also counts the very late events the live one had left out (49,870 views against 49,679), because its first batch has no watermark yet.
- **Lag monitoring changes:** tools that measure lag from consumer-group offsets cannot see this job. The freshness alert, which watches the landing folder, would have to compare the topic's latest offsets with the checkpoint's instead. Porting that check, about a day's work, is part of making the swap, and the queue version must not go live without it.
- **A stopped job does not hold messages:** if it stays down past retention, the checkpoint's offsets point at deleted messages. Spark's default (`failOnDataLoss` = true) then stops the query rather than skip silently; that default is kept.

### Partitions: ordering and scaling

- **Ordering:** messages are keyed by `session_id`, so all of a session's events go to one partition and stay in order there. There is no order across partitions, and nothing in the job needs one: the event key does not depend on order, and the watermark takes the latest event time across all partitions. Events with a blank `session_id` have no key and are spread across partitions.
- **Scaling:** Spark reads each partition as its own task, so 3 partitions allow 3 parallel readers. On 2 CPUs that adds nothing, and the load test's limit was processing, not reading ([load_test_report.md](../load_test_report.md)). Partitions can be added later, but that moves keys to new partitions, so a session's events can briefly arrive out of order. That is harmless here for the same reason.

### Retention and recovery

The topic keeps messages for **7 days** (`retention.ms` = 604,800,000, `cleanup.policy` = `delete`), after which they are gone. The landing folder keeps every file. The folder is therefore the stronger record:
- **Drill 2's rebuild** of the scoreboard reads the day's history. From the topic, that works only within 7 days.
- **Re-checking an old day** against Finance needs the raw data. From the topic, that is gone after a week.

A swap must either raise retention to cover the longest rebuild or audit Kloud Kart needs, or keep writing the feed to archive files as well.

## Alternatives considered

### Alternative A: swap to the topic now

- **How it would work:** the web team publishes to the topic instead of the folder; the job runs with `FEED_SOURCE=kafka`.
- **Why it is attractive:**
  - **No growing folder:** the listing cost that grows with the landing folder, about 2 s per trigger at 24,000 files, disappears.
  - **More readers:** other teams could read the same stream.
- **Why rejected:**
  - **New operations work** five weeks before the fashion sale: a broker to run and monitor.
  - **A broken alert:** the freshness alert needs porting.
  - **Weaker history:** retention must be decided, or history shrinks to 7 days.
  - **Nothing Nana would notice:** the folder already meets 30 s with a 3.3 s median, and daily archiving fixes the listing cost more cheaply (ADR-001).

### Alternative B: use the broker's consumer-group offsets as the position

- **How it would work:** a consumer that commits its offsets to the broker in a consumer group, instead of Spark's checkpoint.
- **Why it is attractive:**
  - **Visible lag:** standard tools show it per group.
  - **Position survives a lost checkpoint.**
- **Why rejected:** Spark's Kafka source does not resume from group offsets. A committed offset can also disagree with what reached the database, so the position must live with the data: in the checkpoint, as now, or in the same PostgreSQL transaction for a non-Spark consumer (ADR-001, Alternative A).

## Consequences

- **What this buys:**
  - **A cheap later swap:** about 70 lines of job code, every guarantee re-proven, and the folder path unchanged.
  - **The re-upload risk answered for the topic too:** a re-sent afternoon onto the topic added 0 events and left the scoreboard's fingerprint unchanged.
- **What this costs:**
  - **A second path to keep working:** `FEED_SOURCE=kafka` has no automated test against a broker. It is covered by real runs, each reconciled: this proof, a lost checkpoint and a broker restart.
  - **The broker itself, if it ever runs:** 225.8 MiB of memory, and about 7% of one CPU idle after the run.
- **What it costs the client if I am wrong:** if the web team moves to a queue sooner than expected, the job is ready but the alert is not. Freshness would go unwatched until the alert's lag check is ported, which is about a day's work.
- **What would make me revisit this:**
  - **More readers:** a second team or system needs the live stream; a queue serves many readers, a folder does not.
  - **The web team publishes to a queue anyway.**
  - **Growth past one machine:** traffic grows towards ADR-001's flip point, so parallel readers matter.
  - **The trial review on 2027-02-28,** whichever comes first.

## What this survives

- **A whole re-sent afternoon onto the topic, twice:** 0 new events, and the scoreboard unchanged. The scoreboard's watermark during the second replay was 00:48:53 and the replayed events were from 00:56 to 01:18, so it was the de-duplication step, not the late-data cut-off, that stopped them.
- **A job that reads from the earliest message after a fresh start:** reconciled exactly, including the late events it left out.
- **A lost checkpoint:** all 115,970 messages read again from the earliest, 0 new events, reconciled exactly ([evidence/lost_checkpoint_topic.txt](../evidence/lost_checkpoint_topic.txt)).
- **A broker restart during a live feed:** the job carried on without a restart, and all 4,668 messages published around the restart were loaded and reconciled exactly ([evidence/broker_restart_topic.txt](../evidence/broker_restart_topic.txt)).
- **A job down past retention:** by design it stops rather than skip (`failOnDataLoss`, above). Not forced here, because shortening the retention would delete the messages every proof above is checked against.
- **More than one partition per CPU:** no gain to measure on 2 CPUs; the load test showed the limit is processing, not reading.
