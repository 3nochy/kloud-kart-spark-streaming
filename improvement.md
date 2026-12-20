# Improvement beyond the brief: a cart-to-purchase watch per category

## The problem it solves

Nana's example of what went wrong is last month's phone accessories flash sale. Shoppers kept adding to cart without checking out, a clear sign the discount was not enough, and nobody saw it until the next morning's report. The live scoreboard now shows cart adds and purchases per category each minute, but the signal she needs is the relationship between the two, and how it compares with normal. Reading that off a grid of per-minute counts while a sale is running is hard. The rate also differs by category: at the end of the test run below, the usual rate ran from 20.7 purchases per 100 cart adds in Groceries to 24.4 in Appliances. So no single company-wide figure can say what "low" is.

## What I built

A database view, `cart_conversion_watch` ([sql/03_cart_conversion.sql](sql/03_cart_conversion.sql)). The analyst queries it with:

```sql
SELECT * FROM cart_conversion_watch;
```

It returns one row per category:

| Column | Meaning |
|---|---|
| `as_of` | the end of the latest scoreboard minute |
| `recent_cart_adds`, `recent_purchases` | the last 15 minutes |
| `recent_rate_pct` | purchases per 100 cart adds in the last 15 minutes |
| `usual_rate_pct` | the same category's rate over the 2 hours before those 15 minutes |
| `status` | `carts not converting` when the recent rate is below half the usual rate; `too few cart adds to judge` when either span has fewer than 30 cart adds; otherwise `normal` |

How it is built and checked:

- **It reads only the scoreboard**, so it inherits the scoreboard's duplicate safety ([decisions/ADR-003-duplicate-safety.md](decisions/ADR-003-duplicate-safety.md)). It adds no process to run.
- **It works out "now" from the latest scoreboard minute, not the clock**, so it still describes the latest data if the feed pauses. The freshness alert covers a stopped feed.
- **Five tests prove each status with known counts:** [jobs/tests/test_cart_conversion.py](jobs/tests/test_cart_conversion.py). The tests insert scoreboard minutes dated 2099 in a transaction that is always rolled back.

**Why "below half":** I replayed the view's rule as of every minute of a 30-minute normal feed and a 10-minute flash sale ([evidence/cart_conversion_history.txt](evidence/cart_conversion_history.txt)).

| Period | Minutes judged, per category | Recent rate as a share of the usual rate |
|---|---:|---|
| Normal feed | 16 | 0.66 to 1.25 |
| Flash sale | 10 | 0.76 to 1.19 |

Across all 104 category-minutes judged, no category's rate fell below 0.66 of its usual rate. So "below half" gave no false alarm, and a genuine halving, the pattern Nana describes, stands clear of normal variation.

## What it is worth to Nana

- **She sees the problem during the sale, not the next morning.** A category whose shoppers stop buying what they put in their carts shows `carts not converting` within 15 minutes. That leaves most of a two-hour flash sale to deepen the discount or fix the checkout, instead of finding out the next morning.
- **It answers her question directly.** The rule compares each category with its own normal, so the analyst does not have to know that Appliances usually converts better than Groceries.
- **The trial makes its case.** This is what marketing was promised and the third-party dashboard would have to match: action during the promotion, from numbers that are not double-counted.

## What it cost

- **Build effort:** one SQL view of 64 lines and one test file. No new service, container or job change.
- **Running cost:** querying it took under 1 ms on 354 scoreboard rows. The scoreboard grows by about 5,800 rows a day (1,440 minutes × 4 categories).
- **What I could not show:** the flag firing on live data. The generator's flash sale doubles traffic but does not change how often carts convert, so the flag only fires in the tests. The first real sale with a weak discount is its real test.
- **Limits that come with the design:**
  - **The usual rate catches up.** It is the 2 hours before the latest 15 minutes, so a sale that converts badly from its first minute is flagged against the pre-sale rate, but after about 2 hours the "usual" rate has caught up with it.
  - **Low volume can go quiet.** The test feed gave 675 to 1,046 cart adds per category in 15 minutes. At much lower real volumes, some 15-minute spans may fall below 30 cart adds and show `too few cart adds to judge`. The span would then need lengthening.
