# Latency report: landed to queryable

How long a file of shopper events takes, from landing in the folder to its rows being queryable in PostgreSQL, measured on real runs of the job.

## Answer

**The 30-second target held for every file while the job was running.** Over the normal 20-minute feed, 400 files became queryable in 3.3 s at the median and 12.5 s at worst; none took more than 30 s.

It does not hold while the job is down. Files that land during an outage wait until it is back: after a 69-second outage the worst file took 95.4 s, and the job was back under target 32 s after it was restarted. The freshness alert exists for this case.

## The machine

Every figure here was measured on this setup.

| | |
|---|---|
| Spark container | 2 CPUs and 4096 MiB (Docker limits from `.env`: `SPARK_CPUS=2`, `SPARK_MEM_LIMIT=4g`), driver memory 2 GB, Spark 4.1.3 in local mode |
| PostgreSQL container | PostgreSQL 16, no CPU or memory limit, `shared_buffers=256MB` (docker-compose.yml) |
| Host | Intel Core i7-10510U, 8 logical CPUs, 15.5 GiB memory; Windows with WSL2 (kernel 6.18), Docker 29.10.1 |
| Landing and checkpoint folders | the WSL Linux disk, bind-mounted into the Spark container (see "Where the folders live") |
| Job settings | events query every 5 s, scoreboard query every 30 s ([jobs/shopper_stream.py](jobs/shopper_stream.py)) |

## How it is measured

- **Landed:** the file's modification time. The generator writes each file under a hidden `.partial` name and renames it when complete, so this is when the finished file appeared.
- **Queryable:** `loaded_at` in `ingested_files`. It is written in the same transaction as the file's events, as its last statement, so the rows become visible to other sessions a few milliseconds later, at the commit.
- **Clocks:** the generator runs in WSL and PostgreSQL in Docker; both run on the same WSL2 kernel. Reading both clocks back to back three times gave readings 0.11 s apart, within the 0.26 s each reading took, so any offset is below a tenth of a second at most and does not affect a 30-second target.
- **Tool:** [jobs/tools/measure_latency.py](jobs/tools/measure_latency.py) reports every file that landed in a time window. Percentiles are nearest-rank, so each figure is one real file's time.

## Run 1: the normal feed, job running throughout

`event_generator.py --cohort cohort_1` (one file every 3 s for 20 minutes), landed 2026-12-19 21:16:07 to 21:36:09 UTC with the job already running. Evidence: [evidence/latency_normal_feed.txt](evidence/latency_normal_feed.txt).

| Files | Min | Median | p95 | p99 | Max | Mean | Over 30 s |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 400 | 0.5 s | 3.3 s | 5.8 s | 7.5 s | 12.5 s | 3.5 s | 0 |

The feed delivered 31,657 rows in 20 minutes 2 seconds: **about 26 events per second**, the baseline for the load test.

Where the time goes:

- **Waiting for the next trigger:** up to 5 s, about 2.5 s on average. This is the largest part.
- **The batch itself:** 239 batches carried data; they took 0.7 s at the median, 2.1 s at p95.
- **Sharing two CPUs with the scoreboard:** the scoreboard query runs every 30 s and its batches took 1.9 s on average. The slowest events batches after the first (2.9 to 4.9 s) each ran at the same moment as a scoreboard batch.
- **The first batch after a quiet spell:** the slowest batch, 10.2 s, was the run's first file after the job had sat idle for about 90 seconds; it produced the 12.5 s maximum.

## Run 2: the job killed and restarted

A 6-minute feed (21:36:56 to 21:42:57 UTC). Two minutes in, the job was killed with `SIGKILL`, as a crash would; it was restarted 69 seconds later. Evidence: [evidence/latency_restart.txt](evidence/latency_restart.txt).

| Time (UTC) | What happened |
|---|---|
| 21:38:56 | Job killed. Both queries had committed every batch they had started, so nothing was in flight. |
| 21:40:05 | Restart command run (`spark-submit`) |
| 21:40:14 | Spark session up, both queries started from their checkpoints (9 s) |
| 21:40:32 | First batch committed: the 27 files that landed meanwhile, in one 8.7 s batch |
| 21:40:37 | Latency back to 2 to 6 s, 32 s after the restart command |

| Files | Median | p95 | Max | Over 30 s |
|---:|---:|---:|---:|---:|
| 120 | 4.1 s | 77.4 s | 95.4 s | 22 |

The 22 files over 30 s are exactly the ones that landed between the kill and 21:39:59; each waited for the outage plus the 27 s the restart took to commit its first batch. In practice, any outage longer than about 3 seconds leaves at least one file over 30 s, and a restart clears the backlog within about half a minute.

The reconciliation run after the restart found every event, quarantined row and scoreboard count exactly as the files require: 80,648 events across 1,280 files ([evidence/reconcile_after_restart.txt](evidence/reconcile_after_restart.txt)).

## Where the folders live

Spark lists the whole landing folder on every trigger and writes several small checkpoint files per batch, so a slow folder adds to every batch. The repository sits in a Windows folder; the same test on three folders inside the Spark container ([jobs/tools/folder_speed.py](jobs/tools/folder_speed.py), [evidence/folder_speed.txt](evidence/folder_speed.txt)):

| Folder | Write 3,000 small files | List and read their sizes |
|---|---:|---:|
| Windows folder, bind-mounted (the repository's `jobs/`) | 11.82 s | 2,451 ms |
| WSL Linux disk, bind-mounted (the landing folder) | 0.32 s | 7 ms |
| The container's own disk | 0.50 s | 10 ms |

Listing a growing landing folder on the Windows disk would take seconds per trigger by the end of a single day's files, so `.env` points `LANDING_DIR` and `CHECKPOINT_DIR` at folders on the WSL Linux disk. The generator still runs from WSL and writes straight into them.

## Reproducing these figures

```bash
# folder speeds
docker compose exec spark python3 /opt/kloudkart/jobs/tools/folder_speed.py \
    /opt/kloudkart/landing /opt/kloudkart/jobs /tmp

# latency of every file that landed in a window (UTC), with the job running
docker compose exec spark sh -c 'cd /opt/kloudkart/jobs/tools && \
    python3 measure_latency.py --since "2026-12-19 21:16:07" --until "2026-12-19 21:36:09"'
```
