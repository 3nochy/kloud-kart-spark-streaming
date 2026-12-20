# Kloud Kart live shopper events

A Spark Structured Streaming job that loads Kloud Kart's shopper-event feed into PostgreSQL within seconds of each file landing.

- **Two queries.** One loads every checked event into `shopper_events`, with rejected rows in `quarantined_rows`. The other keeps per-category, per-minute counts of views, cart adds and purchases in `category_scoreboard`.
- **Both writes are duplicate-safe** against re-sent files, late events and crash replays.
- **A separate service emails the on-call person** when data is more than 30 seconds old.
- **Everything runs in the lab's Docker containers**, from the feed and a local `.env`.

## Deliverables

| Brief item | Where |
|---|---|
| 1. Data diagnosis | [data_findings.md](data_findings.md) |
| 2. Streaming job and SQL for every table | [jobs/shopper_stream.py](jobs/shopper_stream.py), [sql/](sql/) |
| 3. ADRs: writing to PostgreSQL, duplicate safety, late data | [ADR-002](decisions/ADR-002-writing-to-postgres.md), [ADR-003](decisions/ADR-003-duplicate-safety.md), [ADR-004](decisions/ADR-004-late-data.md) |
| 3. Latency report | [latency_report.md](latency_report.md) |
| 4. Load test and "Is Spark justified at this volume?" | [load_test_report.md](load_test_report.md), [ADR-001](decisions/ADR-001-is-spark-justified.md) |
| 5. Freshness alert | [jobs/freshness_alert.py](jobs/freshness_alert.py), [ADR-005](decisions/ADR-005-freshness-alert.md), [evidence/freshness_alert_demo.txt](evidence/freshness_alert_demo.txt) |
| 6. Runbook and post-mortem | [runbook.md](runbook.md), [postmortem.md](postmortem.md) (Drill 1, the job killed mid-batch, rehearsed on a live feed) |
| 7. Memo to Nana | [client_memo.md](client_memo.md) |
| 8. Improvement beyond the brief | [improvement.md](improvement.md) |
| Stretch: swapping the folder for a queue | [ADR-006](decisions/ADR-006-queue-swap.md), [evidence/kafka_swap_proof.txt](evidence/kafka_swap_proof.txt) |

Raw output for every figure in those documents is in [evidence/](evidence/); [its index](evidence/README.md) gives each file's command and date.

## Improvement beyond the brief

**Cart-to-purchase watch per category** ([improvement.md](improvement.md)). The view `cart_conversion_watch` ([sql/03_cart_conversion.sql](sql/03_cart_conversion.sql)) compares each category's purchases per cart add over the last 15 minutes with its own rate over the 2 hours before. It flags `carts not converting` when the rate falls below half. That is the signal Nana missed in last month's phone accessories flash sale, visible while a sale is still running.

## How it works

```
storefront (event_generator.py)
   │  CSV files, written as .partial then renamed
   ▼
landing folder ──► events query (every 5 s) ──► shopper_events, quarantined_rows, ingested_files
               └─► scoreboard query (every 30 s) ──► category_scoreboard ──► cart_conversion_watch
                                                                 ▲
freshness-alert (every 10 s): compares landed files with ingested_files, emails on-call via Mailpit
```

Design decisions and their reasons are in [decisions/](decisions/).

- **Raw writes:** each events batch is written in one transaction, upserted on a key built from the event's ID and cleaned content ([ADR-002](decisions/ADR-002-writing-to-postgres.md), [ADR-003](decisions/ADR-003-duplicate-safety.md)).
- **The scoreboard:** it de-duplicates on the same key, waits 30 minutes for late events, and writes running totals ([ADR-004](decisions/ADR-004-late-data.md)).
- **Restarts:** each query has its own checkpoint, so a restart resumes exactly where it stopped. A scoreboard change that its saved state cannot absorb ships under a new query name and table (runbook, Drill 2).
- **A queue instead of the folder:** with `FEED_SOURCE=kafka` the same job reads the `shopper-events` topic, with its own checkpoints. The swap was run and proven in a separate database schema, `topic`, but is not recommended yet ([ADR-006](decisions/ADR-006-queue-swap.md)).

### Where rows are checked, and where errors go

- **Validation:** [jobs/feed_rules.py](jobs/feed_rules.py) applies the rules in this order: column count, blank `event_id`, unreadable `event_time` (four formats read), unknown `event_type`, product not in the catalog, quantity below 1 on a cart add or purchase, unusable price on a cart add or purchase. A row failing any rule goes to `quarantined_rows` with its raw line and the reason; it is never dropped or allowed to crash the job.
- **Database errors:** [jobs/postgres_sink.py](jobs/postgres_sink.py) retries a failed transaction whole, 25 times 5 s apart, so the job keeps trying for at least 2 minutes and rides out a database restart. A 60-second outage during a live feed lost and doubled nothing ([evidence/database_outage.txt](evidence/database_outage.txt)). After that the job stops and the freshness alert fires.
- **Diagnostics:** a failure to record a batch's progress is logged as a warning and does not stop loading.
- **The alert service:** it logs and retries any error in a check, and keeps running. If the database stays unreachable for more than 30 s, it emails `[DATABASE UNREACHABLE]`, then an all-clear when it answers again.

## Prerequisites

- Docker with Compose, and Python 3 on the host. The generator and the load-test driver use only the standard library.
- On Windows: WSL2. The landing, checkpoint and log folders must be on the WSL Linux disk, not under `/mnt/c`. Listing 3,000 files took 2,451 ms on the Windows folder and 7 ms on the WSL disk ([latency_report.md](latency_report.md), Before / after).

## Setup

1. **Create `.env`** from [.env.example](.env.example), and give `POSTGRES_PASSWORD` and `PGPASSWORD` the same new random value. Generate it straight into the file, so it is never printed or typed anywhere:

   ```bash
   tr -d '\r' < .env.example > .env     # the example has Windows line endings
   password=$(openssl rand -hex 24)
   sed -i "s/^POSTGRES_PASSWORD=.*/POSTGRES_PASSWORD=$password/; s/^PGPASSWORD=.*/PGPASSWORD=$password/" .env
   unset password
   ```

2. **Point the folders at the Linux disk.** In `.env`, set `LANDING_DIR`, `CHECKPOINT_DIR` and `LOG_DIR` to folders such as `~/kloudkart-5b/landing`. Create them, writable by the container's `spark` user (uid 185):

   ```bash
   mkdir -p ~/kloudkart-5b/{landing,checkpoints,logs} && chmod 777 ~/kloudkart-5b/*
   ```

   If port 4040 is taken, set `SPARK_UI_PORT` to a free one.

3. **Start the containers:** the database, Spark, Mailpit and the freshness alert.

   ```bash
   docker compose up -d --build
   docker compose --profile alerts up -d
   ```

4. **Create the tables, the catalog and the views** (once):

   ```bash
   for file in sql/01_tables.sql sql/02_product_catalog.sql sql/03_cart_conversion.sql; do
       docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1' < "$file"
   done
   ```

5. **Start the job** in the background, as in [runbook.md](runbook.md), "Start the job":

   ```bash
   docker compose exec -d spark sh -c \
     'spark-submit /opt/kloudkart/jobs/shopper_stream.py >> /opt/kloudkart/logs/shopper_stream.log 2>&1'
   ```

6. **Run the feed** into the landing folder:

   ```bash
   python3 event_generator.py --cohort cohort_1 --out ~/kloudkart-5b/landing
   ```

7. **Check the result:** query the tables, or prove they match the files exactly. The check can run while the feed is live; files that landed in the last minute are listed as still arriving:

   ```bash
   docker compose exec spark sh -c 'cd /opt/kloudkart/jobs/tools && python3 reconcile.py \
       --landing /opt/kloudkart/landing --checkpoints /opt/kloudkart/checkpoints'
   ```

   The last line should read `Result: everything matches`. Alert emails appear at http://localhost:8025.

Stopping, health checks and recovery are in [runbook.md](runbook.md).

## Tests

36 tests, run inside the Spark container: 18 for the row rules, 10 for the alert's decisions, 5 for the cart-to-purchase view and 3 for the per-file load record. The view and load-record tests need the database; they write only inside a transaction that is rolled back.

```bash
docker compose exec spark sh -c 'PYTHONPATH=$(ls /opt/spark/python/lib/*.zip | tr "\n" ":") \
    python3 -W ignore::ResourceWarning -m unittest discover -s /opt/kloudkart/jobs/tests -t /opt/kloudkart/jobs'
```

## Tools

Each tool's header gives its exact command; the results are in [evidence/](evidence/).

| Tool | What it does | Runs in |
|---|---|---|
| [profile_feed.py](jobs/tools/profile_feed.py) | Profiles the feed with the standard library, sharing no code with the job; source of [data_findings.md](data_findings.md) | spark container |
| [reconcile.py](jobs/tools/reconcile.py) | Recomputes every event key and scoreboard count from the landed files (or, with `--source topic`, a copy of the topic) and compares them with the tables | spark container |
| [dump_topic.py](jobs/tools/dump_topic.py) | Copies every message on the topic into files, with each row's partition and offset, for `reconcile.py --source topic` | spark container |
| [inflight.py](jobs/tools/inflight.py) | After a crash, names the batch that was in flight and whether its transaction committed | spark container |
| [measure_latency.py](jobs/tools/measure_latency.py) | Landed-to-queryable time for every file in a time window | spark container |
| [folder_speed.py](jobs/tools/folder_speed.py) | Times writing and listing small files in a folder | spark container |
| [load_test.py](jobs/tools/load_test.py) | Drives the generator in rate steps and records latency, CPU and memory per step | host |
| [simple_loader_speed.py](jobs/tools/simple_loader_speed.py) | Times a plain one-process loader on the same files, for ADR-001 | spark container |

## Layout

```
.
├── client_memo.md, data_findings.md, improvement.md,
│   latency_report.md, load_test_report.md, postmortem.md,
│   runbook.md                                           deliverables
├── decisions/            ADR-001 to ADR-006
├── docker-compose.yml    database, Spark, Mailpit, freshness alert (Redpanda for the stretch)
├── .env.example          every setting; copy to .env, which Git ignores
├── event_generator.py    the web team's feed simulator, unchanged
├── evidence/             raw output behind every reported figure, indexed in evidence/README.md
├── jobs/
│   ├── shopper_stream.py   the streaming job: both queries
│   ├── feed_rules.py       parsing and row checks
│   ├── postgres_sink.py    transactional writes to PostgreSQL
│   ├── freshness_alert.py  the alert service
│   ├── tests/              unit and database tests
│   └── tools/              profiling, reconciliation, latency and load-test tools
├── spark/Dockerfile      Spark 4.1.3 with the PostgreSQL driver, psycopg and kafka-python
└── sql/                  01 tables, 02 product catalog, 03 cart-to-purchase view
```

## Security

- **No password is written anywhere in the repository.** Code and containers read the database password from the environment, which Compose fills from the git-ignored `.env`. Tools inside the containers connect with those same variables, or use `psql`'s local trust inside the database container.
- **Personal data:** the feed names no one. A shopper appears only as a pseudonymous `customer_id` (blank for guests) and `session_id`, with `city` and `device`; there are no names, emails, phone numbers or addresses. `shopper_events` keeps those fields, because Finance's reconciliation works event by event, and `quarantined_rows` keeps each rejected raw line for diagnosis. Everything built for reading, `category_scoreboard`, `cart_conversion_watch` and `daily_category_totals`, holds totals per category only. Logs, alert emails and the files in `evidence/` hold counts, file names and example values, never a shopper's ID. The lab's feed is the web team's simulator output; real data would carry the same fields.
- **Every published port listens on `127.0.0.1` only:** PostgreSQL (`POSTGRES_PORT`), the Spark UI, Mailpit and Redpanda can be reached from this machine, never from the network. The containers talk to each other by service name inside the Compose network. PostgreSQL also needs the password from `.env`.
