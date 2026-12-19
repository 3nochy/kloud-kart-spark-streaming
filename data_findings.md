# Data findings: the shopper-event feed

What is wrong with the feed Kloud Kart's storefront drops into the landing folder, how each problem was found, what it would do to Nana's numbers if nobody caught it, and what the pipeline does about it. Problems are ranked by how much they could move purchase counts and revenue, the figures Finance checks.

## Where the figures come from

| | |
|---|---|
| Feed | `event_generator.py --cohort cohort_1`, the normal run: one file every 3 seconds for 20 minutes, 2026-12-19 10:41:01 to 11:01:03 UTC |
| Check | [jobs/tools/profile_feed.py](jobs/tools/profile_feed.py), standard-library Python that shares no code with the streaming job |
| Output | [evidence/feed_profile_cohort_1.txt](evidence/feed_profile_cohort_1.txt) |
| Command | `docker compose exec spark python3 /opt/kloudkart/jobs/tools/profile_feed.py --landing /opt/kloudkart/landing --through-sequence 401 > evidence/feed_profile_cohort_1.txt` |

The same cohort always produces the same feed, so the run can be repeated. `--through-sequence 401` keeps the profile to this run's files when later runs land in the same folder. Every count below is in the output file.

## Every row accounted for

The run wrote 400 files (sequence 2 to 401, none missing) holding 31,657 rows, the number the generator reported. Each row gets exactly one outcome, by the first rule it fails, in the order the job applies them:

| Outcome | Rows | Of which purchases |
|---|---:|---:|
| Accepted: view | 26,306 | 0 |
| Accepted: cart add | 4,036 | 0 |
| Accepted: purchase | 872 | 872 |
| Quarantined: product not in the catalog | 219 | 5 |
| Quarantined: event time unreadable | 89 | 2 |
| Quarantined: wrong number of columns | 79 | 0 |
| Quarantined: quantity below 1 on a cart add or purchase | 30 | 8 |
| Quarantined: price unusable on a cart add or purchase | 26 | 7 |
| **Total** | **31,657** | **894** |

Accepted rows: 26,306 + 4,036 + 872 = 31,214. Quarantined rows: 219 + 89 + 79 + 30 + 26 = 443. Together, 31,214 + 443 = 31,657, every row in the files.

The 31,214 accepted rows include 228 identical copies of another accepted row. Counted once each, they are **30,986 distinct events: 26,120 views, 4,003 cart adds and 863 purchases** (31,214 − 228 = 30,986). Those are the numbers the tables must hold after this run.

The quarantine table stores 441 of the 443 quarantined rows: 2 of the 30 rows quarantined for their quantity are identical copies of another, and the table keeps each distinct raw line once.

## Findings, most dangerous to revenue first

### 1. Purchases are spelled four ways, one of them `checkout`

- **Found by** counting every `event_type` value: 11 spellings for three events. Views arrive as `view`, `View`, `product_view` and `PAGE_VIEW`; cart adds as `add_to_cart`, `cart_add` and `AddToCart`; purchases as `purchase` (468), `PURCHASE` (154), `Purchase` (141) and `checkout` (131).
- **Why `checkout` is a purchase:** of the 129 session-and-product pairs with a `checkout`, none also has a purchase, and 126 follow a cart add, the same pattern as real purchases (738 of 753 purchase pairs follow a cart add). A checkout that was only a step towards paying would sit beside a purchase, not replace it.
- **Effect if uncaught:** counting only `purchase` misses 426 of 894 purchase rows, so the scoreboard shows about half the real purchases and a promotion looks like it failed. This is the abandoned-cart pattern Nana wants to catch, created by the data instead of by shoppers.
- **Handling:** every spelling is mapped, case ignored, to `view`, `cart_add` or `purchase`. A spelling not on the list is quarantined, not guessed.
- **Cost if `checkout` is wrong:** if checkout is not a sale, purchases are overstated by 131 rows (about 15%). Finance's daily total settles it on the first day the two are compared.

### 2. Some prices are in pesewas

- **Found by** looking at the `currency` column: 365 rows say `GHp`, with whole-number prices such as `4209`. All 357 of them that hold a whole number for a known product are exactly that product's cedi price times 100 (product 9022 sells at GHS 42.09).
- **Effect if uncaught:** read as cedis, the pesewa-priced purchases, worth GHS 32,616.45, become GHS 3,261,645.00, and the run's purchase revenue of GHS 1,892,776.82 reads as about GHS 5.12 million.
- **Handling:** `GHp` prices are divided by 100. Nothing is wrong with these rows; they only need converting.

### 3. Event times come in four formats, and some cannot be read at all

- **Found by** masking digits in `event_time`: `2026-12-19 10:40:51` (25,160 rows), ISO with an offset `2026-12-19T10:35:04+00:00` (4,086), epoch milliseconds `1797676859542` (1,725), and day-first `19/12/2026 10:40` with no seconds (518). Every offset seen is `+00:00`.
- **Unreadable:** 89 rows: `0000-00-00 00:00:00` (30), `2026-13-45 99:99:99` (21), blank (19) and `not_a_date` (19).
- **Effect if uncaught:** a job that reads one format loses 6,329 rows (20%), 167 of them purchases. The day-first format is the subtle one: read month-first, 5 March becomes 3 May. This run only covers the 19th, which cannot be a month, so the run itself proves day-first; days 1 to 12 would not.
- **Handling:** all four formats are read into UTC; the 89 unreadable rows are quarantined with the reason.

### 4. The same event can arrive twice, and two different events can share an ID

- **Found by** grouping rows on `event_id`: 31,324 distinct IDs among 31,657 rows, with 328 IDs repeated.
  - 225 IDs are **identical copies**: every column equal, 230 extra rows, all inside the same file. 11 of the extra rows are purchases.
  - 103 IDs are **collisions**: two rows with the same ID but a different time, session, product and usually customer, 206 rows, 3 of them purchases. These are different events.
- **Effect if uncaught:** keeping copies counts 11 purchases twice, the error Nana fears most. Removing duplicates by `event_id` alone goes wrong the other way: it deletes 103 real events, 3 of them purchases.
- **Handling:** an event is identified by its ID together with its content, so identical copies collapse to one row and collisions stay as two. The ADR on duplicate safety defines the key; the re-upload incident is tested against it in its own run.

### 5. Events arrive late, some by more than a day

- **Found by** comparing each event's time with the time in its file's name:

  | Late by | Rows | Purchases |
  |---|---:|---:|
  | 0 to 30 s | 30,032 | 853 |
  | 31 s to 2 min | 399 | 9 |
  | 2 to 10 min | 349 | 12 |
  | 10 to 30 min | 578 | 15 |
  | 30 to 60 min | 0 | 0 |
  | 1 to 24 h | 105 | 2 |
  | over 24 h | 26 | 1 |

  The late rows fall in two groups: up to about 25 minutes, then a gap, then rows a whole number of hours late (2 to 30 hours), as if held back and sent later. No event is dated after its file once the file name's rounding to the second is allowed for.
- **Effect if uncaught:** a scoreboard that closes each minute when the next one starts never counts the 1,457 late rows, 39 of them purchases. The 26 rows more than a day late belong to the previous day, so yesterday's total changes after Finance has seen it.
- **Handling:** every late event still lands in the raw table, so daily totals stay exact. The scoreboard waits a defended length of time for late events before closing a window; the late-data ADR sets it from this table.

### 6. Some prices are junk that looks like a price

- **Found by** checking each product's price: every product (9001 to 9026) has one price, and all 30,803 ordinary cedi prices match it. The other 200 values are `GHS 240.00` (49), `1,240.00` (41), blank (41), `null` (35) and `N/A` (34). The two that look like prices are the same whatever the product.
- **Effect if uncaught:** stripping the text and commas turns them into GHS 240 and GHS 1,240 whatever was bought, a wrong figure that looks right.
- **Handling:** price only matters on cart adds and purchases. 27 of those rows have an unusable price (20 cart adds, 7 purchases); 26 are quarantined for it, and the other one has already failed an earlier rule. On the 173 views the price is not used, so the view still counts.

### 7. Quantities of zero or below

- **Found by** counting `quantity`: 175 rows hold 0, −1 or −2. 145 are views, where quantity has no meaning; 22 are cart adds and 8 are purchases.
- **Effect if uncaught:** a negative purchase quantity reduces revenue and units as if it were a refund, which the feed does not say it is.
- **Handling:** cart adds and purchases need a quantity of at least 1, so 30 rows are quarantined. Views keep their count.

### 8. Product IDs that are blank or unknown

- **Found by** counting rows per `product_id`: 26 products (9001 to 9026) each appear between 1,093 and 1,290 times. The other 221 rows have a blank ID (125) or a five-digit ID seen once or twice (96 rows), 5 of them purchases.
- **Effect if uncaught:** an unknown product cannot be checked against its price or category, so revenue and category totals include values nothing confirms.
- **Handling:** the 26 known products form the catalog table, with the category and price the feed itself shows for each. 219 rows are quarantined for their product; the other 2 have already failed the event-time rule.

### 9. Files without a header, and files with an extra column

- **Found by** reading each file's first line: 385 files start with the 12-column header, 9 start straight with data, and 6 add a 13th column, `ab_variant` (values `A`, `B` or blank).
- **Effect if uncaught:** a reader that assumes every file has a header treats the first event in each of the 9 files as column names, losing 9 events and naming columns after their values.
- **Handling:** the job checks each file's first line before reading it. `ab_variant` is not needed for the scoreboard and is not stored.

### 10. Rows cut short

- **Found by** counting fields per row: 79 rows have between 4 and 11 columns instead of 12. None of them is a purchase.
- **Effect if uncaught:** the missing columns shift or become blank, so price, currency or city is read from the wrong place, or the job fails on the row.
- **Handling:** quarantined, with the raw line kept so it can be replayed if the web team resends it.

### 11. Categories spelled differently, or wrong for the product

- **Found by** comparing each row's category with its product's usual one: 157 rows spell a category another way (`phones & accessories`, `Phones and accessories`, `PHONES AND ACCESSORIES`, `fashion`, `Groceries ` with a trailing space). Separately, 111 rows name a different category from the one their product appears under every other time (4 of them purchases).
- **Effect if uncaught:** the scoreboard shows extra categories with a handful of events each, and moves events between real categories.
- **Handling:** the category comes from the product catalog, not from the row, so both problems disappear from the scoreboard. The row's own category is kept in the raw table.

### 12. Cities with a wrong region attached

- **Found by** listing `city`: 72 rows read like `Takoradi, Greater Accra` or `Lagos, Greater Accra`; Takoradi and Lagos are not in Greater Accra.
- **Effect if uncaught:** no effect on counts or revenue; a city report would show 18 cities instead of 9.
- **Handling:** the text before the comma is kept as the city.

## The re-upload incident, replayed

Last month's outage re-sent a whole afternoon of files. The generator reproduces it:

    python3 event_generator.py --replay <landing folder> --out <landing folder>

- **What it does:** it re-sent the second half of everything that had landed, 240 files (sequences 242 to 483), over 97 seconds. Every copy is byte-identical to its original but arrives **under a new name** with a new sequence number and time, for example `events_000242_20261219T105302.csv` as `events_000484_20261219T115550.csv`.
- **Effect if uncaught:** a reader that remembers which file names it has read takes every copy as new. Here that would have loaded 19,230 rows a second time (57,227 rows in the folder after the replay, 37,997 before) and doubled the afternoon's purchases.
- **Handling:** events and quarantined rows are keyed on their content, not their file, so the copies change nothing. The scoreboard drops a copy it has seen within the last 30 minutes and ignores anything older than its watermark.
- **Proof:** [jobs/tools/reconcile.py](jobs/tools/reconcile.py) recomputes every key from the files without the job's code and compares them with the tables.

| | Before the replay | After the replay |
|---|---:|---:|
| Files in the landing folder | 480 | 720 |
| Rows in the files | 37,997 | 57,227 |
| Distinct events stored (expected) | 37,202 (37,202) | 37,202 (37,202) |
| Quarantined lines stored (expected) | 520 (520) | 520 (520) |
| Scoreboard counts that differ from expected | 0 of 736 | 0 of 736 |
| Evidence | [reconcile_before_replay.txt](evidence/reconcile_before_replay.txt) | [reconcile_after_replay.txt](evidence/reconcile_after_replay.txt) |

These counts cover every run in the folder at the time, not only the normal run profiled above: two short live runs had landed after it.

A further 2-minute live run then sent events late enough to pass the scoreboard's watermark. The scoreboard left out exactly the 16 views the rule predicts and nothing else, while the raw table kept them: 34,090 views stored, 34,074 on the scoreboard ([reconcile_live_late_events.txt](evidence/reconcile_live_late_events.txt)).

## Things that look wrong but are not

| What | Rows | Why it is left alone |
|---|---:|---|
| Blank `customer_id` | 13,354 | Shoppers who are not logged in. The share is about the same on every event: 42% of all full-width rows (13,354 of 31,578) and 42% of purchases (375 of 894), as guest checkout would give. |
| Blank `session_id` | 127 | The event still happened. Sessions are not used for counts. |
| City `Lagos` | 3,206 | As frequent as each Ghanaian city other than Accra (3,047 to 3,290 rows each; Accra 6,284), on every kind of event. That is the pattern of real orders, not of damage. Whether Kloud Kart delivers to Nigeria is for Nana to confirm. |
| Prices in `GHp` | 365 | A real unit, converted (finding 2). |
| `ab_variant` column | 477 | An experiment label on 6 files, not damage. |
| Sequence starts at 2 | | No file is missing between 2 and 401; the numbering simply starts there. |
| Windows line endings | 400 files | Every CSV reader handles them. |

## Checked and found clean

- Every ISO offset is `+00:00`; there is no mix of time zones.
- No file is empty and none starts with a byte-order mark.
- Every `device` is one of `android`, `ios`, `desktop` or `mobile_web`.
- Every repeated identical row sits in the same file as its copy.
- Files appear under a hidden `.partial` name and are renamed when complete. The job reads only `events_*.csv`, so it never reads a half-written file.
