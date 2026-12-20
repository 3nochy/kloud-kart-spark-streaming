# Evidence index

Raw output behind every figure in the reports and ADRs, one file per run. All runs used the `cohort_1` feed, in the Spark container pinned to 2 CPUs and 4096 MiB, unless the file says otherwise. Times are UTC.

`reconcile` stands for the command in [runbook.md](../runbook.md), "What is running":
`docker compose exec spark sh -c 'cd /opt/kloudkart/jobs/tools && python3 reconcile.py --landing /opt/kloudkart/landing --checkpoints /opt/kloudkart/checkpoints'`, with any options shown. Files made since 2026-12-20 02:33 start with the exact command line.

## The feed

| File | What it shows | Produced by | When |
|---|---|---|---|
| [feed_profile_cohort_1.txt](feed_profile_cohort_1.txt) | Every problem in the normal run's 400 files, with counts ([data_findings.md](../data_findings.md)) | `profile_feed.py --landing /opt/kloudkart/landing --through-sequence 401` | 2026-12-19 |
| [generator_ceiling.txt](generator_ceiling.txt) | The generator's top speed, 39,995 events/s | The command in its first lines | 2026-12-20 00:27 |

## Duplicate safety and recovery

| File | What it shows | Produced by | When |
|---|---|---|---|
| [reconcile_before_replay.txt](reconcile_before_replay.txt) | Tables match the files before the re-upload: 480 files | `reconcile` | 2026-12-19 11:55 |
| [reconcile_after_replay.txt](reconcile_after_replay.txt) | 240 files re-sent: every figure unchanged | `reconcile` | 2026-12-19 11:59 |
| [reconcile_live_late_events.txt](reconcile_live_late_events.txt) | 16 views beyond the watermark left out of the scoreboard, kept in the raw table | `reconcile` | 2026-12-19 12:02 |
| [reconcile_after_restart.txt](reconcile_after_restart.txt) | Exact after a hard kill and restart | `reconcile` | 2026-12-19 21:48 |
| [reconcile_after_pause.txt](reconcile_after_pause.txt) | Exact after the job was frozen for 2 minutes | `reconcile` | 2026-12-19 22:48 |
| [reconcile_after_reset.txt](reconcile_after_reset.txt) | Exact after the clean reset that followed the load test | `reconcile` | 2026-12-20 00:19 |
| [drill1_rehearsal_inflight.txt](drill1_rehearsal_inflight.txt) | Drill 1 rehearsal: the batch in flight when the job was killed, and that its transaction had not committed | `inflight.py --checkpoints /opt/kloudkart/checkpoints` | 2026-12-19 23:01 |
| [drill1_rehearsal_reconcile.txt](drill1_rehearsal_reconcile.txt) | Drill 1 rehearsal: exact after the restart | `reconcile` | 2026-12-19 23:06 |
| [drill2_rehearsal_timeline.txt](drill2_rehearsal_timeline.txt) | Drill 2 rehearsal: 1-minute to 5-minute windows on a live feed, and the rollback, step by step | The runbook's Drill 2 steps; batch rows from `stream_progress` | 2026-12-20 01:56 |
| [drill2_rehearsal_reconcile.txt](drill2_rehearsal_reconcile.txt) | Drill 2 rehearsal: the 5-minute scoreboard exact on a live feed | `reconcile --scoreboard-query scoreboard_5min --scoreboard-table category_scoreboard_5min --window-minutes 5` | 2026-12-20 02:01 |
| [drill2_rehearsal_rollback_reconcile.txt](drill2_rehearsal_rollback_reconcile.txt) | Drill 2 rehearsal: the 1-minute scoreboard exact after the rollback | `reconcile` | 2026-12-20 02:05 |
| [database_outage.txt](database_outage.txt) | Database stopped for 60 s during a live feed: the job retried and carried on, alert emails, exact afterwards | `docker compose stop db`, then `start db`; then `reconcile` | 2026-12-20 02:29 |
| [lost_checkpoint_folder.txt](lost_checkpoint_folder.txt) | Events checkpoint lost: every file read again, 0 new events, exact | The commands in the file; then `reconcile` | 2026-12-20 02:36 |

## Latency, load and the Spark question

| File | What it shows | Produced by | When |
|---|---|---|---|
| [folder_speed.txt](folder_speed.txt) | Listing 3,000 files: 2,451 ms on the Windows folder, 7 ms on the WSL disk | `folder_speed.py /opt/kloudkart/landing /opt/kloudkart/jobs /tmp` | 2026-12-19 |
| [latency_normal_feed.txt](latency_normal_feed.txt) | Landed to queryable for the 400-file normal feed: median 3.3 s, max 12.5 s | `measure_latency.py --since "2026-12-19 21:16:07" --until "2026-12-19 21:36:09"` | 2026-12-19 21:36 |
| [latency_restart.txt](latency_restart.txt) | The same around a hard kill and restart | `measure_latency.py --since "2026-12-19 21:36:56" --until "2026-12-19 21:42:57"` | 2026-12-19 21:42 |
| [load_test.csv](load_test.csv), [load_test_run.txt](load_test_run.txt) | Each load step: asked and achieved rate, latency, CPU and memory | `load_test.py --steps normal flash 80 160 320 640 1280 2560 5120 10240 --minutes 3` (run on the host) | 2026-12-19 23:22 |
| [load_test_3840.csv](load_test_3840.csv), [load_test_3840_run.txt](load_test_3840_run.txt) | The 3,840 events/s step | `load_test.py --steps 3840 --minutes 3` | 2026-12-19 23:52 |
| [simple_loader_speed.txt](simple_loader_speed.txt) | A plain one-process loader on the same files, 400 and then 5,000 of them, end to end | `simple_loader_speed.py --landing /opt/kloudkart/landing --files 400`, then `--files 5000` | 2026-12-20 |

## Freshness alert

| File | What it shows | Produced by | When |
|---|---|---|---|
| [freshness_alert_demo.txt](freshness_alert_demo.txt) | The alert firing and clearing while the job was frozen | `docker compose pause spark`, then `unpause spark` | 2026-12-19 22:43 |
| [freshness_alert_incidents.txt](freshness_alert_incidents.txt) | Every incident and email up to then | `SELECT * FROM freshness_alerts`, and Mailpit's API (`GET http://localhost:8025/api/v1/messages`) | 2026-12-20 00:37 |

## Improvement and queue swap

| File | What it shows | Produced by | When |
|---|---|---|---|
| [cart_conversion_history.txt](cart_conversion_history.txt) | The cart-to-purchase rule replayed for every minute of a normal feed and a flash sale | The SQL query printed in the file | 2026-12-20 01:19 |
| [kafka_swap_proof.txt](kafka_swap_proof.txt) | The same job reading the topic, two re-uploads onto it, exact | The steps in the file; `dump_topic.py`, then `reconcile --source topic` | 2026-12-20 01:46 |
| [reconcile_folder_before_swap.txt](reconcile_folder_before_swap.txt), [reconcile_folder_after_swap.txt](reconcile_folder_after_swap.txt) | The folder version still exact before and after the swap's code change | `reconcile` | 2026-12-20 01:46, 01:52 |
| [lost_checkpoint_topic.txt](lost_checkpoint_topic.txt) | Topic checkpoint lost: every message read again, 0 new events, exact | The commands in the file | 2026-12-20 02:39 |
| [broker_restart_topic.txt](broker_restart_topic.txt) | Broker restarted during a live feed: the job carried on, exact | The commands in the file | 2026-12-20 02:43 |
