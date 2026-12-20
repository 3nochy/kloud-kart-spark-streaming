# ADR-003: Identify every event by its content, and write scoreboard totals, not increments

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Enoch Kumi Asamoah

## Context

Double-counting scares Nana more than slowness: a day's purchases must match Finance exactly. The feed gives three ways to count an event twice ([data_findings.md](../data_findings.md)):

- **Identical copies** inside a file: 230 extra rows, 11 of them purchases (F-05).
- **Re-uploads:** a whole afternoon re-sent, byte-identical, under new file names (F-02).
- **Replays:** a batch run again after a crash.

It also makes the obvious fix dangerous: 103 different events share an `event_id` with another event (F-05). Nana wants a plain yes or no, with a reason, for raw events and for the scoreboard.

**Answer: yes, both are duplicate-safe.** The reason is below, and the proof is a reconciliation that recomputes every key from the files.

## Decision

**Raw events.** Each event's key is the SHA-256 of its ID and its cleaned content, joined with `|`:
- the event time in UTC to the second;
- session, customer and product;
- the normalised event type;
- quantity and the price in cedis.

`shopper_events` has that key as its primary key, and every insert is `ON CONFLICT DO NOTHING` (ADR-002). Quarantined lines are keyed on the SHA-256 of the raw line the same way. A copy, a re-upload or a replay produces the same key and adds nothing. Two different events that share an ID differ in content, so both are kept.

**Scoreboard.** The scoreboard query de-duplicates on the same key before counting, with `dropDuplicatesWithinWatermark(event_key)`. It then writes each changed minute's **running total**, upserted with `ON CONFLICT (window_start, category) DO UPDATE`. A replayed batch writes the same totals again instead of adding to them.

A copy arriving after the de-duplication state has forgotten its key is older than the watermark, so it is dropped as late rather than counted (ADR-004).

## Alternatives considered

### Alternative A: key on `event_id`

- **How it would work:** `event_id` as the primary key, and de-duplicate on it.
- **Why it is attractive:** the feed calls it the event's identifier; it is short and needs no hashing.
- **Why rejected:** it deletes 103 real events, 3 of them purchases, because different events share an ID (F-05). A purchase lost is as wrong in Finance's total as one counted twice.

### Alternative B: remember file names already loaded

- **How it would work:** skip any file whose name is already in `ingested_files`, or rely only on Spark's record of files read.
- **Why it is attractive:** Spark already does it; nothing per row.
- **Why rejected:** re-uploaded files arrive under new names (F-02). This would have loaded the replayed afternoon's 19,230 rows a second time. The job does keep the file record, but for latency and reconciliation, not as the defence.

### Alternative C: scoreboard adds each batch's counts to the stored ones

- **How it would work:** `views = views + excluded.views` on conflict.
- **Why it is attractive:** works with append-mode output and needs no running state.
- **Why rejected:** a replayed batch, after a kill between the database commit and Spark's own commit, would add its counts twice. Writing totals makes the replay harmless.

### Alternative D: scoreboard counted in SQL from the raw table

- **How it would work:** a view or scheduled query `GROUP BY` minute and category over `shopper_events`, which already holds each event once.
- **Why it is attractive:** duplicate-safe by construction, with no streaming state. It is the scoreboard ADR-001 recommends if the trial continues.
- **Why rejected for the trial:** the brief asks for the scoreboard to be built into the streaming job from the start. The query took 1.3 s over a busy hour (ADR-001), fine for an analyst but not tested as Nana's live board.

## Consequences

- **What this buys:** every duplicate path in the feed is closed, for raw events and the scoreboard, and reconciliation proves it key by key. [jobs/tools/reconcile.py](../jobs/tools/reconcile.py) recomputes every event key from the landed files without the job's code. It then checks the raw table, the quarantine, every file's row count and every minute-and-category count. Every run listed below ended `Result: everything matches`.
- **What this costs:**
  - **A wider row:** a 64-character key on every row.
  - **Exact copies merge:** two genuinely different events with identical ID and content in every column would collapse to one. Nothing in the feed can tell them apart.
  - **Rebuilds differ slightly:** the scoreboard's de-duplication state holds 30 minutes of keys, and a scoreboard rebuilt from scratch counts some very late events that the live one dropped (ADR-004).
- **What it costs the client if I am wrong:** if the key missed a field that tells two events apart, real events would merge and purchases would be undercounted. Reconciliation would not catch it, because it uses the same definition. The profiler's count does not use the key: it found the 228 accepted rows the key merges, and each is identical to another row in every column.
- **What would make me revisit this:**
  - **The web team sends a real unique ID per event.** The key could then become that ID.
  - **Refunds or corrections arrive as repeated events** with the same content.

## What this survives

Each case was reconciled with nothing lost or counted twice:

| Case | Evidence |
|---|---|
| The normal feed's 230 identical copies | [data_findings.md](../data_findings.md), Reconciliation |
| A replayed afternoon: 240 files under new names, 19,230 rows, 0 new events, 0 of 736 scoreboard counts changed | [evidence/reconcile_after_replay.txt](../evidence/reconcile_after_replay.txt) |
| Late events beyond the watermark: 16 views kept in the raw table, left out of the scoreboard exactly as predicted | [evidence/reconcile_live_late_events.txt](../evidence/reconcile_live_late_events.txt) |
| A hard kill and restart | [evidence/reconcile_after_restart.txt](../evidence/reconcile_after_restart.txt) |
| A two-minute freeze | [evidence/reconcile_after_pause.txt](../evidence/reconcile_after_pause.txt) |
| A kill mid-batch (Drill 1 rehearsal) | [evidence/drill1_rehearsal_reconcile.txt](../evidence/drill1_rehearsal_reconcile.txt) |
| A fresh start | [evidence/reconcile_after_reset.txt](../evidence/reconcile_after_reset.txt) |
