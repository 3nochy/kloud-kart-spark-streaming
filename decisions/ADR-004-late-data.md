# ADR-004: Keep every late event in the raw table; hold scoreboard minutes open for 30 minutes

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Enoch Kumi Asamoah

## Context

Events arrive later than their time says. In the normal run, 1,457 rows came more than 30 seconds after the event, 39 of them purchases. They fall in two groups with an empty gap between ([data_findings.md](../data_findings.md), F-06):

| Late by | Rows | Purchases |
|---|---:|---:|
| 31 s to 2 min | 399 | 9 |
| 2 to 10 min | 349 | 12 |
| 10 to 30 min | 578 | 15 |
| 30 to 60 min | 0 | 0 |
| 1 to 24 h | 105 | 2 |
| over 24 h | 26 | 1 |

Two different numbers need late events handled:

- **Finance's daily totals** must be exact, however late an event is.
- **The live scoreboard** must update roughly every minute during a promotion. A streaming count has to stop updating a minute at some point, or it keeps state for every minute forever.

## Decision

**Raw events: no limit.** Every event that passes the checks is stored in `shopper_events`, however late. Finance's daily figures come from the view `daily_category_totals` over that table, so they include every late event; a total for yesterday can still change when a day-late event lands.

**Scoreboard: 30 minutes.** The scoreboard query sets a watermark of the latest event time seen minus 30 minutes (`LATE_EVENT_ALLOWANCE` in [jobs/shopper_stream.py](../jobs/shopper_stream.py)). An event older than that when it arrives is left off the scoreboard but stays in the raw table. Each minute's count is final once the watermark passes it.

30 minutes is the bottom of the feed's own gap. Every allowance from about 25 to 60 minutes gives the same counts on this feed, because no event arrived 30 to 60 minutes late. The shortest one settles each minute soonest and holds the least state.

## Alternatives considered

### Alternative A: a short allowance, 2 or 10 minutes

- **How it would work:** watermark at 2 or 10 minutes, so minutes settle sooner.
- **Why it is attractive:** less state, and a final count sooner after each minute.
- **Why rejected:** it leaves real activity off the board while a promotion runs. With 10 minutes, the 578 rows 10 to 30 minutes late (15 purchases) never appear. With 2 minutes, 927 rows (27 purchases) never appear. These are the minutes Nana watches to decide whether a discount works.

### Alternative B: a long allowance that catches everything, about 31 hours

- **How it would work:** a watermark of 31 hours, beyond the latest arrival seen (30 hours late).
- **Why it is attractive:** the scoreboard would equal the raw table exactly.
- **Why rejected:** the job would keep every minute of the last 31 hours open, plus the de-duplication keys for that long. At today's 26 events/s that is about 2.9 million keys in a container with 4 GiB. I did not measure it, so I cannot say it fits. It would gain the 131 rows of the 20-minute run, 3 of them purchases, for minutes more than an hour old that nobody watches live. The raw table and daily totals already count them.

### Alternative C: no watermark

- **How it would work:** count every event whenever it arrives.
- **Why it is attractive:** nothing is left out.
- **Why rejected:** the state grows without limit, and the de-duplication step requires a watermark to forget keys. The job would slow down and eventually run out of memory.

## Consequences

- **What this buys:**
  - **Exact daily figures:** Finance's totals include every late event.
  - **A complete live board:** it holds every event up to 30 minutes late, which on this feed is all but the hours-late group.
  - **Bounded state:** state stays at 30 minutes of keys and windows.
- **What this costs:**
  - **The live board is short by the hours-late events:** 131 rows (3 purchases) in the 20-minute normal run. It should never be reconciled against Finance; `daily_category_totals` is the figure for that.
  - **Fresh starts and rebuilds differ.** Spark judges lateness against the watermark the previous batch ran with, because the scoreboard has two stateful steps (de-duplication, then counting). After a fresh start or a Drill 2 rebuild, the first batches have no watermark yet. They count very late events that the running scoreboard would have left out: 5 views after the clean reset. [jobs/tools/reconcile.py](../jobs/tools/reconcile.py) models this exactly ([evidence/reconcile_after_reset.txt](../evidence/reconcile_after_reset.txt)).
- **What it costs the client if I am wrong:** if events 30 to 60 minutes late start to appear, the board would miss them during a promotion while daily totals stayed right. The difference would show as a gap between the board and the raw table for recent minutes.
- **What would make me revisit this:**
  - **The lateness pattern changes**, for example events arriving 30 to 60 minutes late, or the hours-late group disappearing.
  - **Nana wants the board to match the raw table** for older minutes too. In that case the scoreboard should be counted in SQL from the raw table (ADR-003, Alternative D).

## What this survives

- **A live run with events beyond the watermark:** the board left out exactly the 16 views the rule predicts, and the raw table kept them: 34,090 views stored, 34,074 on the board ([evidence/reconcile_live_late_events.txt](../evidence/reconcile_live_late_events.txt)).
- **A fresh start**, where early batches count late events the running board would drop: reconciled exactly ([evidence/reconcile_after_reset.txt](../evidence/reconcile_after_reset.txt)).
- **Restarts and pauses:** the watermark is kept in the checkpoint, so a restart resumes with the same allowance ([evidence/reconcile_after_restart.txt](../evidence/reconcile_after_restart.txt)).
