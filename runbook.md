# Runbook: Kloud Kart live shopper events

For whoever is on call for the shopper data. You do not need to know the code: every step is a command to copy, run from the repository folder, with what you should see.

## What is running

| Part | Where | What it does |
|---|---|---|
| Feed | the landing folder (`LANDING_DIR` in `.env`) | The storefront drops a CSV file of shopper events every few seconds. Files are never deleted: they are the record a rebuild reads from. |
| Streaming job | `spark` container, `jobs/shopper_stream.py` | Two queries. **events** loads every file's events into `shopper_events` within seconds. **scoreboard** keeps per-category counts per minute in `category_scoreboard`. |
| Checkpoints | `CHECKPOINT_DIR` in `.env`, one folder per query | Spark's record of which files each query has finished, and the scoreboard's running counts. They are what makes a restart safe. |
| Database | `db` container, PostgreSQL | The tables Nana's analyst queries. |
| Freshness alert | `freshness-alert` container | Emails `ALERT_EMAIL_TO` when data is more than 30 s behind, and again when it recovers. |
| Mailpit | `mailpit` container | The inbox for those emails: http://localhost:8025 |

Every write is safe to repeat: a file read twice, a batch replayed after a crash or a re-uploaded afternoon adds nothing twice. That is why restarting is always safe.

Two shortcuts used below:

```bash
# run SQL against the analytics database
psql_db() { docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$0"' "$1"; }
# prove the tables match the landed files exactly (takes about a minute)
reconcile() { docker compose exec spark sh -c 'cd /opt/kloudkart/jobs/tools && python3 reconcile.py \
    --landing /opt/kloudkart/landing --checkpoints /opt/kloudkart/checkpoints '"$*"; }
```

`reconcile` can run while the feed is live. It reads the tables at one moment and checks what they had finished by then; files that landed in the last 60 s and are not loaded yet are listed as `Still arriving, not checked`. A file still not loaded after 60 s, or not read by the scoreboard after 120 s, fails the check: the job is stuck or behind, so see [Running but slow](#running-but-slow).

## Start everything after a reboot

```bash
docker compose up -d                          # database and the spark container
docker compose --profile alerts up -d         # Mailpit and the freshness alert
```

Then [Start the job](#start-the-job). A first install also needs the tables, once: see the README.

## Start the job

1. Make sure it is not already running. Two copies on the same checkpoints fail each other.

   ```bash
   docker compose exec spark pgrep -af shopper_stream.py
   ```

   No output means it is stopped. If you see lines, it is running: go to [Check the job](#check-the-job) instead.

2. Start it in the background; it keeps running when you close the terminal.

   ```bash
   docker compose exec -d spark sh -c \
     'spark-submit /opt/kloudkart/jobs/shopper_stream.py >> /opt/kloudkart/logs/shopper_stream.log 2>&1'
   ```

3. Within about 30 seconds the log shows both queries started, then a line per batch:

   ```bash
   docker compose exec spark tail -n 5 /opt/kloudkart/logs/shopper_stream.log
   ```

   ```
   INFO kloudkart.shopper_stream started: events query ..., scoreboard query ...
   INFO kloudkart.postgres_sink events batch 309: 27 files, 2177 rows read, 2133 distinct events (2133 new), ...
   ```

   If no new `started` line appears within a minute, the start failed before it could log (`-d` hides the error). Run the same command without `-d` and without the `>>` redirect to see it on screen; a common cause is a `shopper_stream.log` the container cannot write to, which `docker compose exec spark ls -l /opt/kloudkart/logs/` shows as not owned by `spark` (uid 185). Rename that file and start again.

   If files landed while it was down, its first batch takes them all at once: 27 files took 8.7 s on the last restart, and normal latency returned 32 s after starting.

## Stop the job

```bash
docker compose exec spark pkill -TERM -f shopper_stream.py
docker compose exec spark pgrep -af shopper_stream.py      # repeat until there is no output
```

A stop between or during batches loses nothing: the next start finishes what was left. While it is stopped and files keep landing, the freshness alert fires after about 40 s; that is expected, and it resolves itself once the job is back.

## Check the job

**Healthy** looks like this, all three at once:

- the process is running: `docker compose exec spark pgrep -af shopper_stream.py` shows lines;
- while files are landing, the log gains an `events batch` line every 5 to 10 s, and the last one is recent: `docker compose exec spark tail -n 3 /opt/kloudkart/logs/shopper_stream.log`;
- the newest load is seconds old: `psql_db "SELECT max(loaded_at), now() - max(loaded_at) AS behind FROM ingested_files"`.

For the scoreboard, a `scoreboard batch` line appears about every 30 s while files land.

**Stuck** is the process running, files landing, and no new `events batch` line for more than a minute. The alert's log names the files waiting: `docker compose logs --tail 5 freshness-alert`. The Spark UI shows how long the current batch has run: http://localhost:4040, or the `SPARK_UI_PORT` set in `.env`, tab **Structured Streaming**.

**Down** is no process at all.

**The alert itself** is healthy when `docker compose ps freshness-alert` shows `(healthy)`. `(unhealthy)` means its check loop has stopped, so nothing would email about stale data: restart it with `docker compose --profile alerts restart freshness-alert`.

## The freshness alert fired

The email says how far behind the data is and which file has waited longest. Act in this order:

1. **Is the job running?** `docker compose exec spark pgrep -af shopper_stream.py`
2. **Not running:** read why it stopped, then start it.

   ```bash
   docker compose exec spark tail -n 40 /opt/kloudkart/logs/shopper_stream.log
   ```

   An error naming the database (`connection refused`, `OperationalError`): check `docker compose ps` shows `db` healthy, start it with `docker compose up -d db` if not, then [Start the job](#start-the-job). Any other error: [Start the job](#start-the-job) once; if it stops again with the same error, escalate to the data engineer with the log lines.
3. **Running:** follow [Running but slow](#running-but-slow).
4. **Confirm the recovery:** a `[RESOLVED]` email arrives about 30 s after the data is fresh again. If none comes within 5 minutes of a restart, check the job again.

**`[DATABASE UNREACHABLE]`** means the alert service cannot reach the database, so it cannot measure freshness. Check `docker compose ps db`; if `db` is not running, start it with `docker compose up -d db`. The job retries its writes for at least 2 minutes, so after a short outage it carries on by itself: wait for the `[RESOLVED] ... database reachable again` email, then follow the usual `[FIRING]` steps if one arrives. If the outage was longer, the job has stopped: [Start the job](#start-the-job).

The alert sends one email when data goes stale, one reminder every 30 minutes while it stays stale, and one when it recovers. It will fire for any stop longer than a few seconds, a planned one included.

## Running but slow

The process is running but the data is behind.

- **Batches still finishing, each taking long** (the log's `events batch` lines end in a time of many seconds): the job is short of capacity for the current volume, for example during a large flash sale. It catches up when the traffic drops. Note the time and the batch durations for the data engineer; restarting does not help.
- **No new batch for more than a minute** ([stuck](#check-the-job)): stop and start it. Nothing is lost.

  ```bash
  docker compose exec spark pkill -TERM -f shopper_stream.py
  ```

  Wait for `pgrep` to show nothing, then [Start the job](#start-the-job). If `pgrep` still shows it after a minute, use `pkill -KILL` instead; that is safe too.
- **Database slow or refusing connections:** the job keeps retrying each write for at least 2 minutes (25 attempts, 5 s apart), then stops. Check `docker compose ps`, then as above.

## Drill 1: the job died mid-batch

The job was killed while writing. Bring it back and prove nothing was lost or counted twice.

1. **Confirm it is down.** `docker compose exec spark pgrep -af shopper_stream.py` shows nothing.
2. **Record what was in flight, before restarting.** Once restarted, the replayed batch looks like any other.

   ```bash
   docker compose exec spark python3 /opt/kloudkart/jobs/tools/inflight.py \
       --checkpoints /opt/kloudkart/checkpoints | tee evidence/drill1_inflight.txt
   ```

   For each query it names the batch that was planned but never committed and its files. For the events query it also says whether that batch's database transaction had committed. Either way the restart is safe: committed means the replay inserts no new rows; not committed means the transaction rolled back and the replay inserts them once.
3. **Do not touch the checkpoints.** They are what lets the restart finish the batch.
4. [Start the job](#start-the-job). The first batch replays the in-flight one, with the same number, and then takes the files that landed meanwhile.
5. **Wait until nothing is waiting:** the alert's `[RESOLVED]` email, or `docker compose logs --tail 3 freshness-alert` shows a lag of a few seconds.
6. **Prove it.**

   ```bash
   reconcile | tee evidence/drill1_reconcile.txt
   ```

   It re-reads every landed file without the job's code and must end with `Result: everything matches`: every expected event stored once, no extra, every scoreboard count equal to what the files allow.
7. If it reports a mismatch, do not delete anything; keep both output files and escalate.

A rehearsal of this drill on a live feed, with its timeline, is written up in [postmortem.md](postmortem.md).

## Drill 2: a scoreboard change the checkpoint cannot absorb

Nana asks for the scoreboard to be counted differently, for example by another time window or another grouping. The scoreboard's checkpoint holds running counts in the old shape, so the changed query cannot start from it. The change ships as a new scoreboard version beside the old one; the events query and its checkpoint are not touched.

1. **Make the change in a new version.** In `jobs/shopper_stream.py`:
   - change `category_counts` to the new counting;
   - set `SCOREBOARD_QUERY` to a new name, for example `"scoreboard_v2"`: the new query gets a new, empty checkpoint folder of that name;
   - if the columns change, set `SCOREBOARD_TABLE` to a new table and add its `CREATE TABLE` in a new file in `sql/`; update `SCOREBOARD_COLUMNS` in `jobs/postgres_sink.py` to match;
   - for a new time window, nothing in `jobs/tools/reconcile.py` changes: step 5 passes the window length with `--window-minutes`. For a new grouping, change `expected_scoreboard` there to count the same way, so the proof checks the new shape.
2. **Test** (the commands are at the top of each file in `jobs/tests/`) and create the new table:

   ```bash
   docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1' < sql/<new file>.sql
   ```

3. **Note the switch-over point**, then [Stop the job](#stop-the-job):

   ```bash
   psql_db "SELECT now() AS switch_over, max(updated_at) AS old_scoreboard_last_update FROM category_scoreboard"
   ```

4. [Start the job](#start-the-job). The events query carries on from its checkpoint. The new scoreboard query finds no checkpoint, so its first batch reads every file still in the landing folder, the whole day so far, and builds the day's history in the new shape. A full day's files can take several minutes; the alert may fire meanwhile because both queries share two CPUs.
5. **Prove the switch-over.** When the alert has resolved:

   ```bash
   reconcile --scoreboard-query scoreboard_v2 --scoreboard-table <new table> \
       --window-minutes <new window, in minutes> | tee evidence/drill2_reconcile.txt
   ```

   The feed does not need to stop. `Result: everything matches` means every event in the landed files is counted exactly once in the new scoreboard, before and after the switch-over, apart from events that reached it later than its watermark allows. The first batch has no watermark yet, so the rebuilt history also includes late events the old version had to leave out: its totals for earlier minutes can be higher than the old ones, never lower.
6. **Switch the analyst over** to the new table, and re-point the cart watch view, which reads the scoreboard table by name:

   ```bash
   sed 's/\bcategory_scoreboard\b/<new table>/g' sql/03_cart_conversion.sql | docker compose exec -T db \
       sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1'
   psql_db "SELECT * FROM cart_conversion_watch"
   ```

   Every category should appear with a status, as it did on the old table. With longer windows, `as_of` is the end of the newest window, so it can be up to one window ahead of the clock. Then make the same change in `sql/03_cart_conversion.sql`. Keep the old table as it was at the switch-over until the day is over, for comparison.
7. **Retire the old checkpoint** once step 5 has passed. Nothing reads it any more, so the job can keep running:

   ```bash
   docker compose exec spark mv /opt/kloudkart/checkpoints/scoreboard \
       /opt/kloudkart/checkpoints/retired_scoreboard_$(date -u +%Y%m%d)
   ```

**If the new version is wrong**, go back to the old one while its checkpoint is kept. [Stop the job](#stop-the-job), put the three constants from step 1 back, move the retired folder back to `checkpoints/scoreboard`, re-point the view with the unchanged `sql/03_cart_conversion.sql`, and [Start the job](#start-the-job). The old query resumes where it stopped and, in its first batch, catches up on every file that landed since the switch-over. Then `reconcile` with no options must end with `Result: everything matches`. The new version's checkpoint folder and table stay as they are until someone decides what went wrong.

The rehearsal of this drill, a change to 5-minute windows on a live feed, is in [evidence/drill2_rehearsal_timeline.txt](evidence/drill2_rehearsal_timeline.txt) and [evidence/drill2_rehearsal_reconcile.txt](evidence/drill2_rehearsal_reconcile.txt). The rebuild took 34 s for the day's 98,027 rows; the alert fired for 50 s meanwhile. The rollback was rehearsed too: the old query caught up on 7 minutes in 22 s, the alert fired for 30 s, and the proof matched ([evidence/drill2_rehearsal_rollback_reconcile.txt](evidence/drill2_rehearsal_rollback_reconcile.txt)).

## Checkpoints: when deleting one is safe

Delete or move a query's checkpoint folder only while the job is stopped or no longer runs that query, and from inside the container: the files belong to the container's `spark` user, so a delete from your own shell fails part-way.

| Situation | Safe? | Why |
|---|---|---|
| The job crashed or was killed | **No, keep it** | It is how the restart finishes the in-flight batch and skips every file already done. |
| A scoreboard change its state cannot absorb (Drill 2) | **Retire it** | Move it aside under a new name, as in Drill 2. Delete it only after the new version reconciles. |
| The `events` checkpoint is damaged and the job cannot start | **Yes, as a last resort** | The job re-reads every file in the landing folder. Writes are idempotent, so nothing is stored twice, but the first batch takes as long as reading the whole folder: 23 s for 1,420 files, with 0 new events and an exact reconciliation ([evidence/lost_checkpoint_folder.txt](evidence/lost_checkpoint_folder.txt)). |
| The `scoreboard` checkpoint is damaged | **Yes, with a rebuild** | Its first batch rebuilds every minute from the landed files. Then clear its old progress records, which the proof would otherwise use: `psql_db "DELETE FROM stream_progress WHERE query_name = 'scoreboard'"`, before starting. |
| A checkpoint in `checkpoints/topic` is lost (queue version, ADR-006) | **Yes, with a rebuild** | The job reads the topic again from its earliest message. Its batches are numbered from 0 again, so first clear the topic's per-file and per-batch records, with the job stopped: `docker compose exec -T db sh -c 'PGOPTIONS="-c search_path=topic" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -1 -c "DELETE FROM ingested_files" -c "DELETE FROM stream_progress"'` ([evidence/lost_checkpoint_topic.txt](evidence/lost_checkpoint_topic.txt)). Messages older than the topic's 7-day retention are gone, so this rebuilds only the last 7 days. |
| The landing folder has been emptied or files deleted | **No** | Without the files, a deleted checkpoint cannot be rebuilt. Restore the files first. |

```bash
docker compose exec spark rm -rf /opt/kloudkart/checkpoints/<query folder>
```

## A re-upload happened

Files re-sent by the storefront, under new names, need nothing from you: their events are recognised by content and stored once. To confirm, run `reconcile`; it must end with `Result: everything matches`.
