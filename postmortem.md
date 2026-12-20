# Post-mortem: the streaming job killed mid-batch (Drill 1)

- **Status:** Closed
- **Date:** 2026-12-19, 23:01 to 23:06 UTC
- **Owner:** Enoch Kumi Asamoah
- **The drill:** Drill 1, rehearsed during a live feed: the job was killed with `SIGKILL` (`docker compose exec spark pkill -KILL -f shopper_stream.py`) while it was writing a batch, then recovered using only [runbook.md](runbook.md), "Drill 1: the job died mid-batch". Spark container 2 CPUs, 4096 MiB.

This is blameless: it describes what the system allowed to happen, not who did what.

## Summary

The job stopped without warning while a batch of 2 files was being written. Nothing was lost or counted twice: the batch's database transaction had not committed, so the restarted job wrote it once. Data was over the 30-second target for about 18 seconds, and the latest file was 43 seconds old at worst. The freshness alert told the on-call person 32 seconds after the kill.

## Timeline

Times are UTC, from the job's log, [evidence/drill1_rehearsal_inflight.txt](evidence/drill1_rehearsal_inflight.txt) and the `freshness_alerts` table ([evidence/freshness_alert_incidents.txt](evidence/freshness_alert_incidents.txt)).

| Time | What happened |
|---|---|
| 23:01:02 | Last committed batches before the kill: scoreboard batch 78, then events batch 401 (1 file, 60 rows). |
| 23:01:05 | Events batch 402 planned: 2 files, `events_001433_20261219T230100.csv` and `events_001434_20261219T230103.csv`. |
| 23:01:05 | Job killed while batch 402 was being written. New files keep landing; nothing loads them. |
| 23:01:18 | Restart begun, following the runbook: `inflight.py` named batch 402 as in flight and its transaction as not committed; the job was started again. |
| 23:01:27 | Both queries running again from their checkpoints, with the same query IDs. |
| 23:01:37 | Freshness alert `[FIRING]` email: data 37 s old (alert 2). |
| 23:01:43 | Batch 402 run again: 2 files, 172 rows, 168 events inserted once, 8.1 s. |
| 23:01:48 | Batch 403 caught up the backlog: 13 files, 1,124 rows, 1,106 events. |
| 23:02:28 | `[RESOLVED]` email after 3 healthy checks; stale for 50 s, worst lag 42.9 s. |
| 23:06:35 | Reconciliation: everything matches ([evidence/drill1_rehearsal_reconcile.txt](evidence/drill1_rehearsal_reconcile.txt)). |

## Detection

- **How:** the freshness alert's email to data on-call. The job itself logs nothing when it is killed.
- **How long:** 32 seconds from the kill (23:01:05) to the email (23:01:37). The oldest waiting file crossed the 30-second target first; the alert checks every 10 seconds and fired on the next check.

## Effect on Nana's numbers

- **Late, never wrong.** The oldest waiting file landed at about 23:01:00, so data went over the 30-second target at about 23:01:30. The 15 files that landed while the job was down, about 1,300 events, became queryable between 23:01:43 and 23:01:48: about 18 seconds over target, 43 seconds old at worst. The alert stayed open until 23:02:28 because it waits for 3 healthy checks in a row before resolving.
- **Scoreboard paused for 40 seconds,** from batch 78 at 23:01:02 to batch 79 at 23:01:42. It then caught up the missed minutes.
- **Nothing lost or counted twice.** The reconciliation matched every one of 99,254 events, 1,223 quarantined lines and 1,650 scoreboard counts to the landed files.

## Contributing factors

- **Nothing restarts the job by itself.** It runs as one process started by hand inside the Spark container. When it dies, it stays down until someone acts on the alert.
- **A restart takes about 25 seconds before the first batch commits** (23:01:18 to 23:01:43): Spark starts its session and replays the batch that was in flight. A restart alone therefore uses most of the 30-second target, so any crash breaks it.
- **The first warning is the 30-second alert.** By design it fires only once the target has been missed, so the alert cannot come before Nana's data is already late.

## What went well

- **The in-flight batch was written exactly once.** Each batch's writes are one database transaction, and the checkpoint records a batch only after it commits, so the uncommitted batch 402 was simply run again.
- **The runbook worked cold.** `inflight.py` said which batch was in flight and whether it had committed, and the recovery needed no knowledge of the code.
- **One alert, not a flood:** one `[FIRING]` and one `[RESOLVED]` email for the incident.
- **Proof, not assurance:** the reconciliation checks every event key against the files, without the job's code.

## Follow-up actions

| Action | Owner | Due |
|---|---|---|
| Restart the job automatically when it dies: run it as its own Compose service with `restart: unless-stopped`, so a crash costs about 30 seconds and no phone call | Enoch Kumi Asamoah | Before the fashion sale |
| Measure the restart time again after that change, and keep it under the 30-second target | Enoch Kumi Asamoah | With the change above |
| Run the reconciliation automatically after every restart, and email its result with the `[RESOLVED]` alert | Enoch Kumi Asamoah | Trial review, 2027-02-28 |
| Rehearse Drill 1 with each new on-call person, from the runbook alone | Data on-call lead | Before each person's first on-call week |
