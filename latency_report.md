# Landed-to-queryable latency report

## Target

A file of shopper events must be queryable in PostgreSQL within **30 seconds** of landing in the folder, shown on a real run.

**Result:** the target held for every file while the job was running. Over the normal 20-minute feed, the median file took 3.3 s and the slowest 12.5 s. It does not hold while the job is down: after a 69-second outage the worst file took 95.4 s, and the job was back under target 32 s after the restart command. The freshness alert exists for that case.

## Method

- **Hardware / container spec:**

  | Part | CPU and memory |
  |---|---|
  | Spark container | 2 CPUs and 4096 MiB (Docker limits from `.env`: `SPARK_CPUS=2`, `SPARK_MEM_LIMIT=4g`), driver memory 2 GB, Spark 4.1.3 in local mode |
  | PostgreSQL container | PostgreSQL 16, no CPU or memory limit, `shared_buffers=256MB` (docker-compose.yml) |
  | Host | Intel Core i7-10510U, 8 logical CPUs, 15.5 GiB memory; Windows with WSL2 (kernel 6.18), Docker 29.10.1 |
  | Landing and checkpoint folders | the WSL Linux disk, bind-mounted into the Spark container (see Before / after) |
  | Job settings | events query every 5 s, scoreboard query every 30 s ([jobs/shopper_stream.py](jobs/shopper_stream.py)) |

- **What was timed, from which event to which event:** from the file's modification time to `loaded_at` in `ingested_files`.
  - The generator writes each file under a hidden `.partial` name and renames it when it is complete, so the modification time is when the finished file appeared.
  - `loaded_at` is written in the same transaction as the file's events, as its last statement, so the rows become visible to other sessions a few milliseconds later, at the commit.
  - The generator runs in WSL and PostgreSQL in Docker, on the same WSL2 kernel. I read both clocks back to back three times: the readings were 0.11 s apart, within the 0.26 s each reading took, so any offset is under a tenth of a second.
- **Runs, warm or cold, and which figure is reported:**
  - **Run 1:** one run of the normal feed with the job already running (warm).
  - **Run 2:** one run with the job killed and restarted mid-feed (cold restart).
  - **Figures:** each covers every file that landed in the run's window. Percentiles are nearest-rank, so every figure is one real file's time.
- **How to reproduce:** with the job running (see [runbook.md](runbook.md)), land a feed and report its window:

  ```bash
  LANDING_DIR=$(sed -n 's/^LANDING_DIR=//p' .env)   # reads only this setting from .env
  python3 event_generator.py --cohort cohort_1 --out "$LANDING_DIR"
  docker compose exec spark sh -c 'cd /opt/kloudkart/jobs/tools && \
      python3 measure_latency.py --since "2026-12-19 21:16:07" --until "2026-12-19 21:36:09"'
  # folder speeds, for Before / after
  docker compose exec spark python3 /opt/kloudkart/jobs/tools/folder_speed.py \
      /opt/kloudkart/landing /opt/kloudkart/jobs /tmp
  ```

## Results

| Scenario | Runs | Median (s) | p95 (s) | Worst (s) | Target met? |
|---|---|---|---|---|---|
| Normal feed, job running: 400 files, 21:16:07–21:36:09 UTC ([evidence](evidence/latency_normal_feed.txt)) | 1 | 3.3 | 5.8 | 12.5 | Yes: 0 files over 30 s |
| Job killed 2 minutes into a 6-minute feed, restarted 69 s later: 120 files ([evidence](evidence/latency_restart.txt)) | 1 | 4.1 | 77.4 | 95.4 | No: 22 files over 30 s, all landed during the outage |
| Three times today's traffic plus a flash sale, 160 events/s ([load_test_report.md](load_test_report.md)) | 1 | 3.4 | 5.8 | 8.1 | Yes: 0 files over 30 s |

**Normal feed.** The feed delivered 31,657 rows in 20 minutes 2 seconds, **about 26 events per second**; that is the load test's baseline. The other figures for the run: minimum 0.5 s, p99 7.5 s, mean 3.5 s. Where the time goes:

- **Waiting for the next trigger:** up to 5 s, 2.5 s on average. This is the largest part.
- **The batch itself:** 239 batches carried data. The median batch took 0.7 s, and the p95 batch 2.1 s.
- **Sharing two CPUs with the scoreboard:** scoreboard batches ran every 30 s and took 1.9 s on average. The slowest events batches after the first (2.9 to 4.9 s) each ran at the same moment as a scoreboard batch.
- **The first batch after a quiet spell:** the slowest batch, 10.2 s, came after the job had sat idle for about 90 seconds. It produced the 12.5 s maximum.

**Kill and restart.**

| Time (UTC) | What happened |
|---|---|
| 21:38:56 | Job killed with `SIGKILL`, as a crash would. Both queries had committed every batch they had started, so nothing was in flight. |
| 21:40:05 | Restart command run (`spark-submit`) |
| 21:40:14 | Spark session up; both queries started from their checkpoints (9 s) |
| 21:40:32 | First batch committed: the 27 files that landed meanwhile, in one 8.7 s batch |
| 21:40:37 | Latency back to 2 to 6 s, 32 s after the restart command |

The 22 files over 30 s are exactly the ones that landed between the kill and 21:39:59. Each waited out the outage, plus the 27 s the restart took to commit its first batch. In practice, any outage longer than about 3 seconds leaves at least one file over 30 s, and a restart clears the backlog within about half a minute. The reconciliation after the restart found every event, quarantined row and scoreboard count exactly as the files require: 80,648 events across 1,280 files ([evidence/reconcile_after_restart.txt](evidence/reconcile_after_restart.txt)).

## Before / after

Spark lists the landing folder on every trigger and writes several small checkpoint files per batch, so a slow folder adds to every batch. The repository sits in a Windows folder, so I tested three folders from inside the Spark container ([jobs/tools/folder_speed.py](jobs/tools/folder_speed.py), [evidence/folder_speed.txt](evidence/folder_speed.txt)):

| Query / stage | Before: Windows folder, bind-mounted | After: WSL Linux disk, bind-mounted | Change |
|---|---|---|---|
| Write 3,000 small files (s) | 11.82 | 0.32 | 37× faster |
| List them and read their sizes (ms) | 2,451 | 7 | 350× faster |

The container's own disk took 0.50 s and 10 ms. That is no faster than the WSL disk, and it would lose the files whenever the container was rebuilt. So `.env` points `LANDING_DIR` and `CHECKPOINT_DIR` at folders on the WSL Linux disk, and the generator writes straight into them.

## Caveats

- **One run per scenario.** The normal feed's 400 files give a stable median, but its worst file rests on a single quiet-spell batch.
- **Outages always breach.** Any stop longer than about 3 seconds puts a file over 30 s, whatever the cause. The freshness alert and the runbook cover detection and restart; nothing here prevents the breach.
- **Listing grows with the folder.** Spark's own listing is much slower than the folder test above. During the load test it took 2.1 s with 24,311 files in the folder and up to 3.1 s with 32,856. The normal feed adds about 28,800 files a day. These runs had at most 1,280 files in the folder, so they do not show that cost; loaded files need moving out of the folder before the job runs for days ([decisions/ADR-001-is-spark-justified.md](decisions/ADR-001-is-spark-justified.md)).
- **Same host.** The generator, the containers and any other work share the host's 8 CPUs. Spark is held to its 2 CPUs; PostgreSQL is not limited.
