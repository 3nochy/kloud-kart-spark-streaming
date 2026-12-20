# ADR-005: Watch freshness from a separate service and email once per incident

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Enoch Kumi Asamoah

## Context

Nana wants to hear from the system, not from a shopper, when the numbers stop being fresh, meaning when a file has taken more than 30 seconds to become queryable. The alert has to catch two different failures:

- **The job is down or frozen.** It logs nothing and loads nothing.
- **The job runs but too slowly.** In the load test, every step above 2,560 events/s fell behind and stayed behind ([load_test_report.md](../load_test_report.md)).

It must reach someone who acts. It must also stay useful through a long slowdown: an alert that fires every minute of a flash sale is as useless as none.

## Decision

A small service, `freshness-alert` ([jobs/freshness_alert.py](../jobs/freshness_alert.py)), runs in its own container beside the job. It has 0.25 CPU and 256 MiB, and Docker restarts it if it stops. Every **10 seconds** it measures the lag as the larger of two figures:

- the age of the oldest file in the landing folder that is not yet in `ingested_files`, which grows while the job is down or stuck; and
- the slowest landed-to-queryable time among files loaded since the last check, which catches a job that is running but slow.

When the lag passes **30 seconds** it emails `[FIRING]` to the data on-call address (`ALERT_EMAIL_TO`, `data-oncall@kloudkart.example`). While the lag stays high it sends **one reminder every 30 minutes**, not one per check. It sends `[RESOLVED]` after **3 healthy checks in a row** (30 s). Incidents are stored in `freshness_alerts`, which allows only one open incident at a time, so a restart of the service carries on where it left off.

The checks need the database. If it does not answer for more than 30 seconds, the service emails `[DATABASE UNREACHABLE]` once, and an all-clear when it answers again; the usual `[FIRING]` and `[RESOLVED]` emails then follow from the delay the outage caused.

**Who acts, and first:** the data on-call person. The email itself lists the first steps from [runbook.md](../runbook.md), "The freshness alert fired":
1. Check whether the job is running.
2. If not, start it; the checkpoints make a restart safe.
3. If it is running, read the end of its log and follow "Running but slow".

## Alternatives considered

### Alternative A: alert from inside the streaming job

- **How it would work:** the job's progress listener checks each batch's latency and sends the email itself.
- **Why it is attractive:** no extra container; the job knows its own timings.
- **Why rejected:** it dies with the job. A killed or frozen job, the commonest cause of staleness here (Drill 1, the pause test), would send nothing.

### Alternative B: email on every check that is over target

- **How it would work:** one email per stale check.
- **Why it is attractive:** the simplest logic; nothing to remember between checks.
- **Why rejected:** during the load test's 5-minute overloads, it would have sent about 30 emails per incident instead of 2. That is the flood the brief warns against.

### Alternative C: a lower threshold as an early warning, for example 20 s

- **How it would work:** fire before the promise is broken.
- **Why it is attractive:** a chance to act before Nana's numbers go stale.
- **Why rejected:** the normal feed's worst file took 12.5 s, after an idle spell, so 20 s leaves little margin before false alarms. Most real causes, a dead or frozen job, cross 20 and 30 seconds moments apart anyway. The threshold matches the target Nana was promised, so an alert always means the promise was broken.

### Alternative D: check once a minute

- **How it would work:** the same measure, every 60 s.
- **Why it is attractive:** fewer database queries.
- **Why rejected:** an outage would be noticed up to a minute after the breach. One check costs a folder listing and two small queries, so checking every 10 s costs nothing measurable and keeps detection within 10 s.

## Consequences

- **What this buys:**
  - **Fast detection:** a breach is noticed within one check of the 30-second mark. In the demonstration, the oldest waiting file crossed 30 s at 22:43:57 and the email went out at 22:44:03.
  - **One email per incident:** a long slowdown sends one email, plus a reminder each half hour.
  - **It outlives the job:** the alert keeps working when the job does not.
- **What this costs:**
  - **One more container to run.**
  - **Reliance on email:** if the mail relay fails, the alert is only in the service's log. It logs every check while an incident is open, and a heartbeat every 10 minutes otherwise.
  - **A 24-hour lookback:** files waiting longer than that are not re-checked, because they will have fired long before.
- **What it costs the client if I am wrong:** if the service itself stops and Docker cannot restart it, staleness goes unreported. A Docker health check watches the watcher: the service rewrites a file at every check, and the container shows as unhealthy once that file is a minute old. Docker restarts the service if it exits, but not if it hangs; the runbook's "Check the job" says what to do then.
- **What would make me revisit this:**
  - **On-call moves to a chat tool or pager:** only `send_email` changes.
  - **The target changes.**
  - **Reminders every 30 minutes prove too many or too few** in a real flash sale.

## What this survives

| Case | Emails | Evidence |
|---|---|---|
| Job frozen for 2 minutes during a live feed | 1 FIRING at 22:44:03, 1 RESOLVED at 22:46:14; worst lag 127 s | [evidence/freshness_alert_demo.txt](../evidence/freshness_alert_demo.txt) |
| Job killed mid-batch and restarted (Drill 1 rehearsal) | 1 FIRING at 23:01:37, 1 RESOLVED at 23:02:28; worst lag 43 s | [evidence/freshness_alert_incidents.txt](../evidence/freshness_alert_incidents.txt) |
| Load test overload at 5,120 events/s, stale for 320 s | 1 FIRING, 1 RESOLVED | [evidence/freshness_alert_incidents.txt](../evidence/freshness_alert_incidents.txt) |
| Load test overload at 3,840 events/s, stale for 291 s | 1 FIRING, 1 RESOLVED | [evidence/freshness_alert_incidents.txt](../evidence/freshness_alert_incidents.txt) |
| Database stopped for 60 s during a live feed | 1 DATABASE UNREACHABLE at 02:29:59, then 1 FIRING and 2 RESOLVED; worst lag 68 s | [evidence/database_outage.txt](../evidence/database_outage.txt) |

The 30-minute reminder is proven by the unit tests in [jobs/tests/test_freshness_alert.py](../jobs/tests/test_freshness_alert.py), with firing, holding, resolving and the database-outage rule, because no real incident lasted 30 minutes.
