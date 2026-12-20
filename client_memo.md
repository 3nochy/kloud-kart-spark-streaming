# Memo to Nana

**From:** Enoch Kumi Asamoah, Data Engineering
**Date:** 2026-12-20
**Subject:** Live shopper numbers: what works, re-upload risk, and whether the system is the right size

## What I found

The storefront's feed has 13 problems, all now handled. Three of them would have wrecked the numbers on their own:

- **Purchases arrive under four names**, one of them "checkout": half of all purchases would have been missed.
- **Some prices are in pesewas:** GHS 1.9 million of test sales would have read as GHS 5.1 million.
- **Re-sent files arrive under new names**, so they look new.

Every row of the test run is accounted for: counted once, or set aside with a reason.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Numbers under 30 seconds old | Met. Half of all files arrive in about 3 seconds, the slowest in under 13, even at three times today's traffic during a flash sale. If the system stops, numbers wait, then catch up about 30 seconds after a restart. | Latency and load test reports |
| Numbers Finance can trust, nothing counted twice | Met. After a re-sent afternoon, a crash mid-write, a freeze and a database restart, checking every event against the files found nothing lost or doubled. | Data findings; decisions 2–4 |
| Survives re-sent, late or out-of-order files | Met, with nobody called. | Data findings |
| Scoreboard per category, about every minute | Met: every 30 seconds. Events over 30 minutes late skip the scoreboard but count in daily totals. | Decision 4 |
| Hear from the system when numbers go stale | Met. One email to the on-call person within about 10 seconds, one when it clears, no flood. | Decision 5; runbook |
| Extra | A warning per category when shoppers stop buying what they put in their carts: last month's phone accessories signal, during the sale. | Improvement |

**Can a re-upload count anything twice? No.** Not in daily numbers, not on the scoreboard. Each event is recognised by its contents, not its file's name. I replayed last month's incident: 240 files re-sent, nothing added.

**Is the system the right size? No: it is bigger than you need.** It kept up with 100 times today's traffic. Kloud Kart's traffic is not "big data". A much simpler single program would do this job, today and after tripling, on a small fraction of the machine.

## What I recommend

1. **Keep the current system through the fashion sale.** It works and survives crashes. Rebuilding five weeks out adds risk for no visible gain.
2. **Archive processed files daily.** The incoming folder grows by about 28,800 files a day; beyond about a day's worth, every check slows down.
3. **Compare the first day's purchases with Finance's total.** That settles whether "checkout" is a sale.
4. **If the trial continues, switch to the simpler design.**

## What I could not stand behind

- **That "checkout" is a completed sale.** If not, purchases are about 15% too high.
- **The product list:** built from the feed, not your catalog.
- **The new warning on a real failing sale:** the test feed never produced one.
- **Running for days:** the longest continuous run lasted about an hour.
- **Speeds on other hardware:** all were measured on one ordinary laptop, with the system held to 2 processors and 4 GB of memory.
