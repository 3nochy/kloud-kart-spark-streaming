# ADR-002: Write each micro-batch to PostgreSQL in one transaction, with upserts keyed on content

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Enoch Kumi Asamoah

## Context

PostgreSQL is the analytics database and is not changing. Every micro-batch of the events query produces three kinds of row: new events for `shopper_events`, rejected lines for `quarantined_rows`, and one record per file for `ingested_files`, which latency and reconciliation read. The write must survive three things:

- **A kill mid-write.** Spark replays any batch whose commit it did not record (Drill 1).
- **A re-upload.** A re-sent file carries rows already stored ([data_findings.md](../data_findings.md), F-02).
- **A database hiccup.** A dropped connection should not stop the job.

No password may appear in code, a report or a committed config.

## Decision

Each batch is written by `foreachBatch` through psycopg in **one transaction** ([jobs/postgres_sink.py](../jobs/postgres_sink.py)):

1. The batch's events and quarantined lines go into temporary staging tables with `COPY`.
2. Then `INSERT … ON CONFLICT DO NOTHING` moves them into `shopper_events` (key `event_key`) and `quarantined_rows` (key `quarantine_key`).
3. Then the batch's files go into `ingested_files`, last, so `loaded_at` is as close as possible to the commit.

If the connection fails, the whole transaction is retried, up to 25 attempts 5 s apart: with each failed connection's own wait, at least 2 minutes, longer than the database container takes to restart.

The scoreboard query writes its running totals with `INSERT … ON CONFLICT (window_start, category) DO UPDATE` (ADR-003).

Connection details come from the standard PostgreSQL client variables, which `docker-compose.yml` passes in from the git-ignored `.env`. Nothing in the code reads, stores or logs the password.

## Alternatives considered

### Alternative A: Spark's built-in JDBC writer

- **How it would work:** `batch.write.jdbc(url, "shopper_events", mode="append")` in each `foreachBatch`, once per table. The PostgreSQL JDBC driver is already installed in the container.
- **Why it is attractive:** no extra library, and it writes in parallel from each partition.
- **Why rejected:**
  - **No conflict handling.** It can only append. A replayed batch or a re-uploaded file would either duplicate rows or, with the primary key in place, fail the whole batch with a key violation.
  - **No single transaction.** Each partition and each table commits on its own, so a kill between them leaves events stored without their `ingested_files` record, or the reverse.

  Both break the guarantees Nana asked for.

### Alternative B: append to a staging table, merge on a timer

- **How it would work:** Spark appends raw rows to a staging table; a scheduled SQL job merges them into the real tables every minute and empties the staging table.
- **Why it is attractive:** Spark stays simple, and the merge is plain SQL.
- **Why rejected:** a second moving part with its own schedule, failures and monitoring. A one-minute merge alone would break the 30-second target, which [latency_report.md](../latency_report.md) shows is met with a 3.3 s median by writing directly.

### Alternative C: one `INSERT` per row

- **How it would work:** `executemany` of single-row inserts with `ON CONFLICT DO NOTHING`, straight into the real tables.
- **Why it is attractive:** the simplest code.
- **Why rejected:** one round trip per row. `COPY` into a staging table and one set-based `INSERT` move a whole batch at once; the plain-loader timing wrote 24,000–32,000 rows/s that way on this machine ([decisions/ADR-001-is-spark-justified.md](ADR-001-is-spark-justified.md)).

## Consequences

- **What this buys:**
  - **Safe replays:** a replayed batch inserts only what is missing. In the Drill 1 rehearsal the job was killed with batch 402 planned and its transaction not committed; on restart, batch 402 ran again under the same number and inserted its 168 events once ([evidence/drill1_rehearsal_inflight.txt](../evidence/drill1_rehearsal_inflight.txt), [evidence/drill1_rehearsal_reconcile.txt](../evidence/drill1_rehearsal_reconcile.txt)).
  - **Recoverable state:** a file is in `ingested_files` if and only if its rows are stored, so latency and reconciliation can trust that table.
  - **No password anywhere:** none in code or committed config.
- **What this costs:**
  - **Everything passes through the driver.** Each batch is collected to the Spark driver before it is written. That is fine up to the load test's 39,410-row batches at 2,560 events/s, but it is one of the reasons the job breaks above that ([load_test_report.md](../load_test_report.md)).
  - **A hand-written sink.** A 149-line sink module takes the place of a one-line writer.
- **What it costs the client if I am wrong:** if a write could half-commit, a crash could store events without their file record. Reconciliation would show those events as stored but the file as not loaded; nothing would be counted twice, because the keys still hold.
- **What would make me revisit this:**
  - **Collecting to the driver becomes the limit** at a volume Kloud Kart actually reaches (see ADR-001's flip point).
  - **The database moves behind a pooler** that does not support temporary tables per transaction.

## What this survives

- **A kill mid-batch:** rehearsed (above), and a hard kill between batches ([evidence/reconcile_after_restart.txt](../evidence/reconcile_after_restart.txt)).
- **A two-minute freeze of the job:** reconciled afterwards with nothing lost or doubled ([evidence/reconcile_after_pause.txt](../evidence/reconcile_after_pause.txt)).
- **A re-upload of 240 files:** 0 new events ([evidence/reconcile_after_replay.txt](../evidence/reconcile_after_replay.txt)).
- **A database outage:** the database was stopped for 60 s during a live feed. The job retried each write until it was back, without a restart, and the reconciliation afterwards found nothing lost or doubled ([evidence/database_outage.txt](../evidence/database_outage.txt)). An outage longer than the retries stops the job; the alert service has already emailed by then (ADR-005).
