# ADR 0001: Is Spark justified at this volume?

- Status: accepted, 2026-12-20
- Decision: **No, not at today's volume or at tripling.** Keep the Spark job for the trial, because it is built and drilled and has wide headroom. If the trial continues, replace it with a one-process loader and a scoreboard computed in SQL.

## Context

Nana needs shopper events queryable within 30 seconds of a file landing, a scoreboard that never double-counts, and a system that copes through flash sales and a year of growth (roughly 3×). The job built for the trial is a Spark Structured Streaming job (`jobs/shopper_stream.py`): one query loads events, a second keeps per-minute scoreboard counts. This ADR asks whether that engine is the right size, using measurements only.

## Machine

Every number below comes from this machine:

| Part | CPU and memory |
|---|---|
| Spark container | 2 CPUs, 4096 MiB (Docker limits), driver memory 2 GB, Spark 4.1.3 local mode |
| PostgreSQL container | PostgreSQL 16, no CPU or memory limit, `shared_buffers=256MB` |
| Host | Intel Core i7-10510U, 8 logical CPUs, 15.5 GiB; WSL2, Docker 29.10.1. The generator runs here, beside the containers |

CPU figures are Docker's: 100% is one full CPU, so Spark's ceiling is 200%.

## Load test

`jobs/tools/load_test.py` ran each step once, for 3 minutes, against the running job. It records the rate asked for, the rate the generator achieved, and every file's landed-to-queryable time, read from `ingested_files`. Results are in [evidence/load_test.csv](../../evidence/load_test.csv), plus [evidence/load_test_3840.csv](../../evidence/load_test_3840.csv) for a step added afterwards to narrow down the break. In every step, every generated row was loaded.

| Step | Asked (events/s) | Achieved (events/s) | Files | Median (s) | p95 (s) | Max (s) | Files over 30 s | Spark CPU avg | Spark memory peak | Postgres CPU avg |
|---|---|---|---|---|---|---|---|---|---|---|
| normal feed | | 26.2 | 60 | 3.1 | 5.5 | 5.7 | 0 | 38% | 2,175 MiB | 2% |
| flash sale | | 63.8 | 60 | 3.3 | 5.6 | 5.8 | 0 | 34% | 2,194 MiB | 3% |
| 3× today | 80 | 79.9 | 186 | 3.5 | 5.6 | 6.6 | 0 | 36% | 2,612 MiB | 3% |
| 3× and a flash sale | 160 | 159.9 | 365 | 3.4 | 5.8 | 8.1 | 0 | 36% | 2,727 MiB | 4% |
| | 320 | 319.8 | 725 | 3.6 | 6.3 | 8.5 | 0 | 37% | 2,415 MiB | 4% |
| | 640 | 639.6 | 1,431 | 4.2 | 7.5 | 9.6 | 0 | 60% | 2,526 MiB | 5% |
| | 1,280 | 1,279.1 | 2,849 | 4.7 | 9.5 | 11.7 | 0 | 85% | 2,662 MiB | 6% |
| | 2,560 | 2,557.7 | 5,696 | 11.4 | 20.8 | 24.3 | 0 | 155% | 2,863 MiB | 15% |
| | 3,840 | 3,832.6 | 8,545 | 144.4 | 184.8 | 191.7 | 7,154 | 181% | 3,269 MiB | 12% |
| | 5,120 | 5,108.2 | 11,381 | 174.2 | 214.9 | 223.8 | 10,338 | 179% | 3,406 MiB | 14% |

What the steps show:

- **Today:** the normal feed delivers **26.2 events/s**. The generator's flash-sale mode delivers 63.8 events/s, 2.4× normal; the brief says a flash sale doubles traffic.
- **Growth:** tripled traffic is 80 events/s. Tripled with a flash sale is 160 events/s by the brief's doubling, or 191 events/s using the generator's flash-sale rate. Both held with a median of 3.4–3.6 s.
- **Breaking point:** freshness held at **2,560 events/s**, with a 24.3 s worst file. It broke at **3,840 events/s**. So the job tops out between the two, about 100× today and 13× a tripled flash sale. The generator was not the limit: it achieved its asked rate at every step, and on its own it wrote 40,000 events/s into a scratch folder.
- **Why it broke:** at 3,840 events/s the events query alone just kept up: 5 s batches of about 19,000 rows. Each scoreboard batch (116,000 rows, 25 s) shared the same 2 CPUs, and the events batch running beside it took 26 s. Every late batch made the next one bigger, so the backlog never recovered while the feed ran; batches reached 251,484 rows and 127 s.
- **A cost that grows with time, not traffic:** Spark lists the whole landing folder on every trigger. With 24,311 files in it, one listing took 2.1 s; with 32,856, up to 3.1 s (the job log, 23:51–23:58 UTC). Today's feed adds about 28,800 files a day, so the folder reaches that size within about a day. I measured only up to 32,856 files, so what happens after weeks of files is unverified.

## The simpler design, given a fair hearing

**The design:** one Python process polls the landing folder every few seconds and parses each new file with the same rules. It writes new events with the same `ON CONFLICT (event_key)` and records the file in `ingested_files`, all in one transaction. The scoreboard becomes a SQL query over `shopper_events`. That table already holds each event once, so the scoreboard needs no streaming state and no watermark.

I didn't build it as a pipeline. Instead, `jobs/tools/simple_loader_speed.py` times its three parts on real feed files, in one process, inside the same 2-CPU container. The database write is rolled back. Output: [evidence/simple_loader_speed.txt](../../evidence/simple_loader_speed.txt), one run per size.

| Files (rows) | Parse | Write to Postgres | Both, end to end | Memory peak |
|---|---|---|---|---|
| 400 (31,657) | 28,031 rows/s | 32,007 rows/s | **15,093 rows/s** | 74 MiB |
| 5,000 (405,143) | 25,936 rows/s | 24,079 rows/s | **12,940 rows/s** | 433 MiB |

The scoreboard query took a median of 1.3 s over 5 runs, on an hour that held 2,486,369 events. A tripled flash-sale hour is about 690,000 events, so that hour was more than 3.5× larger.

What the simpler design would need:

- **Today, 26 events/s:** 26 ÷ 13,000 is about 0.2% of one CPU, plus a folder poll. Memory stays under 100 MiB, because a poll holds only a few files.
- **At tripling, up to 191 events/s:** about 1.5% of one CPU, with the same memory.
- **In both cases** it must keep the folder small, by moving loaded files into dated archive folders. That costs nothing at the poller's scale. Because the scoreboard comes from the raw table, it also counts late events that the streaming scoreboard leaves out (16 views in the late-data test).

What the timing leaves out: writes to the quarantine and `ingested_files` tables (about 1.4% of rows are quarantined), folder polling, and any proof against the drills. The figures show where its capacity sits, not that it would work end to end.

## What Spark buys here

- **File tracking and safe restarts with no code of our own.** Its checkpoints remember which files each query finished, and replaying a half-written batch is safe. The drills proved this: every reconciliation, including one after a kill mid-batch, found nothing lost or doubled.
- **A stateful scoreboard that updates incrementally:** windows, the watermark and de-duplication inside the stream.
- **A short path to a queue:** the source changes from a folder to a Kafka topic, and the rest of the job stays the same.
- **A path past one machine,** but only if the database could also take more than one machine's writes.

The simpler design matches the first item with the `ingested_files` table, written in the same transaction (the job already does this). It replaces the second with a SQL query. It could match the third with a consumer that stores its offsets in that same transaction. Only the fourth is unique to Spark, and it is far beyond this volume.

## What Spark costs here

- **Memory and CPU at rest:** 2.0–2.9 GiB of memory and about 0.4 CPU on average at today's 26 events/s. The simpler design would need under 100 MiB and well under 1% of a CPU.
- **Lower throughput on this hardware:** it holds 30 s up to about 2,560 events/s on 2 CPUs, against about 13,000 rows/s for one Python process on one CPU. The JVM, per-batch planning, a second query sharing the CPUs, and collecting each batch to the driver to write it all add overhead.
- **Operations work:** checkpoints that must never be deleted carelessly, a deliberate rebuild procedure for any scoreboard change (Drill 2 in [runbook.md](../../runbook.md)), and a restart that takes about 9 s to start the queries and about 30 s to be fresh again ([latency_report.md](../../latency_report.md)).

## Where the answer flips

Spark becomes the right tool when sustained volume outgrows one process. That happens at about **6,500 events/s**: half the measured 13,000 rows/s, leaving room for flash-sale bursts. It is 250× today and about 34× a tripled flash sale. At that point a single PostgreSQL write path (24,000–32,000 rows/s here) is also near its limit, so the flip means more machines and a different store, not just Spark on this box. On this machine, the Spark job breaks below that volume, between 2,560 and 3,840 events/s.

Needs other than volume could also flip it: joining two live streams, session windows over late data, or several teams reading the same stream. None of those is in the brief.

## Verdict

At 26 events/s today, and at 80–191 events/s after tripling and a flash sale, Spark is not justified. A one-process loader could do the same work in about 1% of the CPU and under a tenth of the memory, with a simpler scoreboard and fewer ways to fail.

The Spark job still meets every requirement, with about 13× headroom over a tripled flash sale, and both drills are rehearsed on it. Replacing it five weeks before the fashion sale would put the trial at risk for no gain Nana would see. So it stays for the trial. If the trial continues, the follow-up is to build and drill the simpler loader.

## Consequences

- Before the job runs for days, move loaded files out of the listed folder (for example into dated archive folders that a rebuild can still read). Otherwise listing time grows by about 2 s for every 24,000 files.
- If the job stays, the next capacity fix is to give the scoreboard query its own CPU, or to compute the scoreboard in SQL. The breaking point came from the two queries sharing 2 CPUs.

## Reproduce

With the job running (see [runbook.md](../../runbook.md)):

```bash
python3 jobs/tools/load_test.py --landing "$LANDING_DIR" \
    --steps normal flash 80 160 320 640 1280 2560 5120 10240 --minutes 3 \
    --out evidence/load_test.csv
docker compose exec spark sh -c 'cd /opt/kloudkart/jobs/tools && \
    python3 simple_loader_speed.py --landing /opt/kloudkart/landing --files 400'
```

`LANDING_DIR` is the host folder set in `.env`: export it, or type the path. The load test stops after the first step with a file over 30 s; that is why the 10,240 step never ran.
