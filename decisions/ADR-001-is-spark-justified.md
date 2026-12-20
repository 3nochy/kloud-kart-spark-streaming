# ADR-001: Is Spark justified at this volume? No: keep it for the trial, replace it if the trial continues

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Enoch Kumi Asamoah

## Context

Nana needs shopper events queryable within 30 seconds of a file landing, and a scoreboard that never double-counts. The system must also cope through flash sales and a year of growth, expected to be about 3×. The job built for the trial is a Spark Structured Streaming job ([jobs/shopper_stream.py](../jobs/shopper_stream.py)): one query loads events, a second keeps per-minute scoreboard counts. Whether that engine is the right size has to be answered from measurements, not from its reputation.

All figures come from one machine:
- **Spark container:** 2 CPUs and 4096 MiB, driver memory 2 GB.
- **PostgreSQL 16:** not limited.
- **Host:** Intel Core i7-10510U, 8 logical CPUs, 15.5 GiB.

Docker's CPU figures count one full CPU as 100%. The measurements are in [load_test_report.md](../load_test_report.md):

| Measured | Events/s | Result |
|---|---:|---|
| Today's normal feed | 26.2 | Median 3.1 s, worst 5.7 s; Spark averaged 38% of one CPU; its memory peaked at 2,175 MiB |
| The generator's flash sale | 63.8 | 2.4× normal; the brief says a flash sale doubles traffic |
| Tripled with a flash sale | 160 (brief) or 191 (generator) | 160 held: median 3.4 s, worst 8.1 s |
| Highest step that held | 2,560 | Worst file 24.3 s; Spark 155% of one CPU |
| First step that broke | 3,840 | Median 144 s: scoreboard batches sharing the 2 CPUs left the events query behind, and the backlog grew |
| Generator on its own | 39,995 | Not the limit |

## Decision

Spark is not justified at today's volume or at tripling. I keep the Spark job for the trial, because it is built, drilled and has 13× headroom over a tripled flash sale. If the trial continues, I replace it with a one-process loader and a scoreboard computed in SQL.

## Alternatives considered

### Alternative A: a one-process loader with a SQL scoreboard, now

- **How it would work:** one Python process polls the landing folder every few seconds and parses each new file with the same rules. In one transaction, it writes new events with the same `ON CONFLICT (event_key)` and records the file in `ingested_files`. The scoreboard becomes a SQL query over `shopper_events`, which already holds each event once, so it needs no streaming state and no watermark. Loaded files move into dated archive folders, so each poll lists only a few.
- **Why it is attractive:** [jobs/tools/simple_loader_speed.py](../jobs/tools/simple_loader_speed.py) timed its parts on real feed files, in one process, inside the same container. The database write was rolled back. One run per size ([evidence/simple_loader_speed.txt](../evidence/simple_loader_speed.txt)):

  | Files (rows) | Parse | Write to PostgreSQL | Both, end to end | Memory peak |
  |---|---|---|---|---|
  | 400 (31,657) | 28,031 rows/s | 32,007 rows/s | 15,093 rows/s | 74 MiB |
  | 5,000 (405,143) | 25,936 rows/s | 24,079 rows/s | 12,940 rows/s | 433 MiB |

  - **What it would need today, at 26 events/s:** about 0.2% of one CPU (26 ÷ 13,000), plus the poll, and under 100 MiB of memory.
  - **What it would need at tripling, up to 191 events/s with a flash sale:** about 1.5% of one CPU and the same memory.
  - **The scoreboard query:** a median of 1.3 s over 5 runs, on an hour holding 2,486,369 events. That is more than 3.5× a tripled flash-sale hour of about 690,000.
  - **The scoreboard would be simpler:** it counts every event, including the late ones that the streaming scoreboard leaves out (16 views in the late-data test).
- **Why rejected:** not on capacity. It is rejected for the trial because it exists only as timings. They leave out the quarantine and `ingested_files` writes (about 1.4% of rows are quarantined) and the folder poll, and the loader has never been run against the drills. Building and proving it would take the weeks before the fashion sale, for no change Nana would see.

### Alternative B: keep Spark as the long-term design

- **How it would work:** the current job stays. More capacity would come from giving the scoreboard its own CPUs, or from a cluster.
- **Why it is attractive:** it already works and has been drilled. Its checkpoints give file tracking and safe restarts with no code of our own, and every reconciliation, including one after a kill mid-batch, found nothing lost or doubled. It also offers a short path to a queue: only the source changes, from a folder to a Kafka topic.
- **Why rejected:** at this volume it costs more than it gives. It uses 2.0–2.9 GiB of memory and about 0.4 CPU on average for 26 events/s, where Alternative A needs under 100 MiB and well under 1% of a CPU. On this hardware it holds 30 s only up to about 2,560 events/s on 2 CPUs, against about 13,000 rows/s for one Python process on one CPU. Alternative A covers Spark's advantages too:
  - **File tracking:** the `ingested_files` table, written in the same transaction (the job already does this).
  - **The scoreboard:** a SQL query instead of streaming state.
  - **The queue:** a consumer that stores its offsets in that same transaction.

## Consequences

- **What this buys:** the trial runs on a pipeline that held the 30-second target up to 2,560 events/s, with every generated row loaded at each step, and that has survived a kill mid-batch, a re-upload and an outage. Nothing is rebuilt five weeks before the fashion sale.
- **What this costs:**
  - **Machine:** about 2–3 GiB of memory and 0.4 CPU for a job that one small process could do.
  - **Operations:** checkpoints that must never be deleted carelessly, and a deliberate rebuild procedure for any scoreboard change (Drill 2 in [runbook.md](../runbook.md)).
  - **Restarts:** about 9 s to start the queries and about 30 s to be fresh again ([latency_report.md](../latency_report.md)).
  - **A folder that grows:** Spark lists the whole landing folder on every trigger. That took 2.1 s with 24,311 files and 3.1 s with 32,856, and today's feed adds about 28,800 files a day. Loaded files must be moved out of the listed folder before the job runs for days.
- **What it costs the client if I am wrong:** if traffic grows far faster than expected, the job breaks at 2,560–3,840 events/s, at least 13× above a tripled flash sale. The freshness alert would show it before Nana did. If the simpler loader turns out harder than its timings suggest, the trial keeps the Spark job, which already works, so the cost is only the time spent trying.
- **What would make me revisit this:**
  - **Volume:** Spark becomes the right tool when sustained traffic outgrows one process, at about **6,500 events/s**. That is half the measured 13,000 rows/s, leaving room for bursts, and 250× today's volume. A single PostgreSQL write path (24,000–32,000 rows/s here) is near its limit there too, so the flip means more machines and a different store, not just Spark on this machine.
  - **Other needs:** joining two live streams, session windows over late data, or several teams reading the same stream. None of those is in the brief.
  - **The trial:** if it ends, the decision lapses with it.

## What this survives

- **Growth and flash sales:** tripled traffic with a flash sale (160 events/s held with a 3.4 s median), and up to 2,560 events/s, 13× more.
- **A kill mid-batch, an outage and a re-upload:** each reconciled with nothing lost or doubled (see [runbook.md](../runbook.md) and [data_findings.md](../data_findings.md), F-02).
- **Not:** sustained traffic of 3,840 events/s or more, or weeks of files left in the landing folder. Both are covered under Consequences above.

To reproduce, with the job running:

```bash
LANDING_DIR=$(sed -n 's/^LANDING_DIR=//p' .env)   # reads only this setting from .env
python3 jobs/tools/load_test.py --landing "$LANDING_DIR" \
    --steps normal flash 80 160 320 640 1280 2560 5120 10240 --minutes 3 \
    --out evidence/load_test.csv
docker compose exec spark sh -c 'cd /opt/kloudkart/jobs/tools && \
    python3 simple_loader_speed.py --landing /opt/kloudkart/landing --files 400'
```
