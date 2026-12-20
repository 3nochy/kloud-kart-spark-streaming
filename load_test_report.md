# Load test report

## Target

Each step must keep every file queryable within **30 seconds** of landing. The test measures what the normal feed delivers, then raises the rate in steps: well past today's volume, past tripling, and past tripling with a flash sale on top. It stops when freshness breaks or the generator cannot keep up.

**Result:** the job holds 30 s up to **2,560 events/s**, about 100× today's 26 events/s and 13× a tripled flash sale. It breaks at **3,840 events/s**. The generator was not the limit: it achieved the rate asked at every step. At load, correctness was checked by row count only (rows generated = rows loaded at every step); the key-by-key reconciliation was skipped for memory, as explained under Caveats.

## Method

- **Hardware / container spec:**

  | Part | CPU and memory |
  |---|---|
  | Spark container | 2 CPUs, 4096 MiB (Docker limits), driver memory 2 GB, Spark 4.1.3 in local mode |
  | PostgreSQL container | PostgreSQL 16, no CPU or memory limit, `shared_buffers=256MB` |
  | Host | Intel Core i7-10510U, 8 logical CPUs, 15.5 GiB; WSL2, Docker 29.10.1. The generator runs here, beside the containers |

  CPU figures are Docker's: 100% is one full CPU, so Spark's ceiling is 200%. They are averages and peaks of samples taken about every 2 seconds while each step ran and drained.

- **What was timed, from which event to which event:** for each file, from landing (its modification time) to queryable (`loaded_at` in `ingested_files`, written in the transaction that commits its rows), as in [latency_report.md](latency_report.md).
  - **Achieved rate:** the rows the generator reported writing, divided by how long it ran.
  - **Drain:** the time from the generator stopping until every landed file was loaded, checked every 5 s.
- **Runs, warm or cold, and which figure is reported:**
  - **Runs:** one 3-minute run per step, against the job already running (warm), with each step starting only once the previous one had drained.
  - **Figures:** each covers every file that landed during the step. Medians and p95s are actual file times (`percentile_disc`).
  - **Order:** [jobs/tools/load_test.py](jobs/tools/load_test.py) ran the steps in order from 2026-12-19 23:22 UTC and stopped after the first one with a file over 30 s (5,120). The 3,840 step ran separately afterwards, to narrow down the break.
- **How to reproduce:** with the job running (see [runbook.md](runbook.md)):

  ```bash
  LANDING_DIR=$(sed -n 's/^LANDING_DIR=//p' .env)   # reads only this setting from .env
  python3 jobs/tools/load_test.py --landing "$LANDING_DIR" \
      --steps normal flash 80 160 320 640 1280 2560 5120 10240 --minutes 3 \
      --out evidence/load_test.csv
  python3 jobs/tools/load_test.py --landing "$LANDING_DIR" --steps 3840 --minutes 3 \
      --out evidence/load_test_3840.csv
  ```

  The first line reads the host landing folder from `.env`. `normal` and `flash` run the generator at its own pacing; a number is passed to `--rate`.

## Results

Every generated row was loaded at every step. Raw figures: [evidence/load_test.csv](evidence/load_test.csv) and [evidence/load_test_3840.csv](evidence/load_test_3840.csv), with the printed runs in [evidence/load_test_run.txt](evidence/load_test_run.txt) and [evidence/load_test_3840_run.txt](evidence/load_test_3840_run.txt).

| Scenario (rates in events/s) | Runs | Median (s) | p95 (s) | Worst (s) | Target met? |
|---|---|---|---|---|---|
| Normal feed: achieved 26.2 events/s | 1 | 3.1 | 5.5 | 5.7 | Yes |
| Flash sale: achieved 63.8 events/s | 1 | 3.3 | 5.6 | 5.8 | Yes |
| Asked 80 (3× today): achieved 79.9 | 1 | 3.5 | 5.6 | 6.6 | Yes |
| Asked 160 (3× today plus a flash sale): achieved 159.9 | 1 | 3.4 | 5.8 | 8.1 | Yes |
| Asked 320: achieved 319.8 | 1 | 3.6 | 6.3 | 8.5 | Yes |
| Asked 640: achieved 639.6 | 1 | 4.2 | 7.5 | 9.6 | Yes |
| Asked 1,280: achieved 1,279.1 | 1 | 4.7 | 9.5 | 11.7 | Yes |
| Asked 2,560: achieved 2,557.7 | 1 | 11.4 | 20.8 | 24.3 | Yes |
| Asked 3,840: achieved 3,832.6 | 1 | 144.4 | 184.8 | 191.7 | No: 7,154 of 8,545 files over 30 s |
| Asked 5,120: achieved 5,108.2 | 1 | 174.2 | 214.9 | 223.8 | No: 10,338 of 11,381 files over 30 s |

Resources and batches at each step:

| Step (events/s) | Files | Rows | Drain (s) | Events batches: median / max (s) | Largest batch (rows) | Spark CPU avg / peak (% of one CPU) | Spark memory peak (MiB) | PostgreSQL CPU avg / peak (% of one CPU) |
|---|---:|---:|---:|---|---:|---|---:|---|
| normal | 60 | 4,718 | 6 | 0.7 / 2.2 | 224 | 38 / 196 | 2,175 | 2 / 10 |
| flash | 60 | 11,527 | 6 | 0.7 / 1.7 | 488 | 34 / 196 | 2,194 | 3 / 44 |
| 80 | 186 | 14,448 | 6 | 0.8 / 2.2 | 492 | 36 / 173 | 2,612 | 3 / 15 |
| 160 | 365 | 28,817 | 6 | 0.7 / 3.4 | 862 | 36 / 194 | 2,727 | 4 / 46 |
| 320 | 725 | 57,633 | 6 | 0.8 / 3.7 | 1,696 | 37 / 196 | 2,415 | 4 / 14 |
| 640 | 1,431 | 115,263 | 6 | 1.3 / 4.7 | 3,309 | 60 / 198 | 2,526 | 5 / 56 |
| 1,280 | 2,849 | 230,459 | 6 | 1.7 / 6.7 | 8,697 | 85 / 201 | 2,662 | 6 / 56 |
| 2,560 | 5,696 | 460,856 | 6 | 4.9 / 15.2 | 39,410 | 155 / 201 | 2,863 | 15 / 79 |
| 3,840 | 8,545 | 691,228 | 131 | 6.4 / 127.4 | 251,484 | 181 / 229 | 3,269 | 12 / 119 |
| 5,120 | 11,381 | 921,601 | 164 | 26.5 / 147.5 | 397,693 | 179 / 202 | 3,406 | 14 / 127 |

What the steps show:

- **Today and growth:** the normal feed delivers 26.2 events/s. The generator's flash-sale mode delivers 63.8, which is 2.4× normal; the brief says a flash sale doubles traffic. So a tripled flash sale is 160 events/s by the brief, or 191 by the generator. Both held at a median of about 3.5 s, and Spark averaged about a third of one CPU.
- **Where the time goes:** up to 1,280 events/s the median barely moves, because most of it is the wait for the next 5-second trigger. The batches themselves grow from 0.7 s to 1.7 s at the median.
- **Why 3,840 broke:** at that rate the events query alone just kept up, with 5 s batches of about 19,000 rows. Each scoreboard batch (116,000 rows, 25 s) shared the same 2 CPUs, and the events batch running beside it took 26 s. Every late batch made the next one bigger, so the backlog never recovered while the feed ran; batches reached 251,484 rows and 127 s. Batch timings are in `stream_progress`, and the job log shows `Current batch is falling behind`.
- **The generator's ceiling:** on its own, writing into a scratch folder rather than the landing folder, it achieved 39,995 events/s against 40,000 asked: 599,961 rows in 15.0 s, using 80% of one host CPU ([evidence/generator_ceiling.txt](evidence/generator_ceiling.txt)). So the job broke well before the generator did.

## Before / after

None: these figures are the baseline for any capacity change. The two changes that would move the breaking point are giving the scoreboard its own CPUs, or computing it in SQL. They are weighed in [decisions/ADR-001-is-spark-justified.md](decisions/ADR-001-is-spark-justified.md), not built.

## Caveats

- **One run per step.** Each step ran once, for 3 minutes. That brackets the breaking point between 2,560 and 3,840 events/s. A finer step would not change the verdict in ADR-001, which flips at about 6,500 events/s, above both.
- **The folder grew during the test.** Spark lists the whole landing folder on every trigger. Just after the 5,120 step, that listing took 2.1 s with 24,311 files in the folder; during the 3,840 step, which ran last, it took up to 3.1 s with 32,856. Later steps therefore carried more listing cost than earlier ones, and 3,840 the most. The normal feed adds about 28,800 files a day, so a long-running job meets the same cost without any rise in traffic.
- **The generator shared the host.** It ran on the same 8 host CPUs as the containers; Spark was held to its 2 CPUs.
- **Checked by count, because this test measures speed.** For every step, the rows generated equal the rows loaded (`rows_generated` and `rows_loaded` in [evidence/load_test.csv](evidence/load_test.csv)). Correctness is proven key by key by the reconciliations of the normal feed, the replay, the restarts, the outages and the drills; over the test's 2.6 million rows, that check needs more memory than the container has free beside the running job. After the test, the landing files were moved to an archive folder and the tables emptied, to start the drills clean.
