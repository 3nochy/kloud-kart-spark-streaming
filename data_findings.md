# Data findings — Kloud Kart

## Summary

This covers what is wrong with the shopper-event feed that Kloud Kart's storefront drops into the landing folder: how each problem was found, what it would do to Nana's numbers if nobody caught it, and what the pipeline does about it. Findings are ranked by how far they could move purchase counts and revenue, the figures Finance checks.

- **Feed:** `event_generator.py --cohort cohort_1`, the normal run: one file every 3 seconds for 20 minutes, 2026-12-19 10:41:01 to 11:01:03 UTC. The same cohort always produces the same feed, so the run can be repeated.
- **Check:** [jobs/tools/profile_feed.py](jobs/tools/profile_feed.py), standard-library Python that shares no code with the streaming job. Its output is [evidence/feed_profile_cohort_1.txt](evidence/feed_profile_cohort_1.txt); every count below is in that file unless another file is linked.
- **Command:** `docker compose exec spark python3 /opt/kloudkart/jobs/tools/profile_feed.py --landing /opt/kloudkart/landing --through-sequence 401 > evidence/feed_profile_cohort_1.txt`. `--through-sequence 401` keeps the profile to this run's files when later runs land in the same folder.
- **Result:** 13 problems. Three of them could each move revenue or purchases by half or more: purchases spelled four ways (F-01), re-uploaded files arriving under new names (F-02), and prices in pesewas (F-03). All 31,657 rows are accounted for below: 30,986 distinct events stored and 443 rows quarantined with a reason.
- **Checked and clean:** no file is empty or starts with a byte-order mark, every `device` is one of four known values, and every repeated identical row sits in the same file as its copy.

## Reconciliation

The run wrote 400 files (sequence 2 to 401, none missing). Each row gets exactly one outcome: the first rule it fails, in the order the job applies them.

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Rows the generator reported writing | 31,657 | | Its own count for the run |
| Rows read from the 400 files | 31,657 | 0 | No file or row missing |
| After the width check | 31,578 | −79 | Wrong number of columns (F-11); none of them a purchase |
| After the event ID check | 31,578 | 0 | No row has a blank `event_id` |
| After the event time check | 31,489 | −89 | Event time unreadable (F-04); 2 purchases |
| After the event type check | 31,489 | 0 | Every spelling maps to view, cart add or purchase (F-01) |
| After the product check | 31,270 | −219 | Product not in the catalog (F-09); 5 purchases |
| After the quantity check | 31,240 | −30 | Quantity below 1 on a cart add or purchase (F-08); 8 purchases |
| After the price check | 31,214 | −26 | Price unusable on a cart add or purchase (F-07); 7 purchases |
| Accepted rows | 31,214 | | 26,306 views, 4,036 cart adds, 872 purchases |
| Distinct events | 30,986 | −228 | Identical copies counted once (F-05): 26,120 views, 4,003 cart adds, 863 purchases |
| Rows quarantined | 443 | | 79 + 89 + 219 + 30 + 26; 22 of them purchases |
| Quarantined lines stored | 441 | −2 | 2 of the 30 quantity rows are identical copies; the table keeps each distinct raw line once |

Accepted plus quarantined: 31,214 + 443 = 31,657, every row in the files. The tables must hold 30,986 events after this run, and they did when the job first loaded it.

## Findings, ranked by risk

### F-01: Purchases are spelled four ways, one of them `checkout` — Severity: Critical

- **What it is:** 11 spellings for three events. Views arrive as `view`, `View`, `product_view` and `PAGE_VIEW`; cart adds as `add_to_cart`, `cart_add` and `AddToCart`; purchases as `purchase` (468), `PURCHASE` (154), `Purchase` (141) and `checkout` (131).
- **How I detected it:** I counted every `event_type` value. To decide whether `checkout` is a purchase, I paired sessions with products. None of the 129 session-and-product pairs with a `checkout` also has a purchase, and 126 of them follow a cart add, the same pattern as real purchases (738 of 753 purchase pairs follow a cart add). A checkout that was only a step towards paying would sit beside a purchase, not replace it.
- **Scale:** 426 of 894 purchase rows use a spelling other than `purchase`.
- **Effect on the client's number:** counting only `purchase` shows about half the real purchases, so a promotion looks like it failed. This is the abandoned-cart pattern Nana wants to catch, created by the data instead of by shoppers.
- **What I did about it:** every spelling is mapped, case ignored, to `view`, `cart_add` or `purchase`. A spelling not on the list is quarantined, not guessed.
- **Residual risk:** if a checkout is not a sale, purchases are overstated by 131 rows, about 15%. Finance's daily total settles it the first day the two are compared.

### F-02: Re-uploaded files arrive under new names — Severity: Critical

- **What it is:** last month's outage re-sent a whole afternoon of files. Every copy is byte-identical to its original but arrives under a new name, with a new sequence number and time: for example, `events_000242_20261219T105302.csv` arrives again as `events_000484_20261219T115550.csv`.
- **How I detected it:** I replayed the incident with the generator (`python3 event_generator.py --replay <landing folder> --out <landing folder>`) and compared the copies with their originals. It re-sent the second half of everything that had landed, 240 files (sequences 242 to 483), over 97 seconds.
- **Scale:** 19,230 rows sent a second time. The folder held 37,997 rows before the replay and 57,227 after.
- **Effect on the client's number:** a reader that remembers which file names it has read takes every copy as new, and doubles the afternoon's purchases and revenue.
- **What I did about it:** events and quarantined rows are keyed on their content, not their file name, so the copies change nothing. The scoreboard drops a copy it has seen within the last 30 minutes and ignores anything older than its watermark. [jobs/tools/reconcile.py](jobs/tools/reconcile.py) recomputes every key from the files, without the job's code, and compares them with the tables. Before the replay: 480 files, 37,202 distinct events stored of 37,202 expected, 520 quarantined lines of 520, and 0 of 736 scoreboard counts different ([reconcile_before_replay.txt](evidence/reconcile_before_replay.txt)). After the replay: 720 files, and every one of those figures unchanged ([reconcile_after_replay.txt](evidence/reconcile_after_replay.txt)). These counts cover every run in the folder at the time, including two short live runs that landed after the normal run.
- **Residual risk:** a re-sent copy whose content was changed, not just renamed, counts as a new event. The incident as replayed did not do that.

### F-03: Some prices are in pesewas — Severity: Critical

- **What it is:** 365 rows have `GHp` in the `currency` column and whole-number prices such as `4209`.
- **How I detected it:** I counted the `currency` values, then compared each `GHp` price with its product's cedi price. All 357 that hold a whole number for a known product are exactly that cedi price times 100: product 9022 sells at GHS 42.09.
- **Scale:** 365 rows. The pesewa-priced purchases are worth GHS 32,616.45.
- **Effect on the client's number:** read as cedis, those purchases become GHS 3,261,645.00. The run's purchase revenue of GHS 1,892,776.82 would read as about GHS 5.12 million.
- **What I did about it:** `GHp` prices are divided by 100. Nothing else is wrong with these rows.
- **Residual risk:** a currency code other than `GHS` or `GHp` makes a cart add or purchase quarantined, so a new code shows up as a quarantine count rather than a wrong number.

### F-04: Event times come in four formats, and some cannot be read — Severity: High

- **What it is:** `2026-12-19 10:40:51` (25,160 rows), ISO with an offset `2026-12-19T10:35:04+00:00` (4,086), epoch milliseconds `1797676859542` (1,725), and day-first `19/12/2026 10:40`, with no seconds (518). A further 89 rows cannot be read at all: `0000-00-00 00:00:00` (30), `2026-13-45 99:99:99` (21), blank (19) and `not_a_date` (19).
- **How I detected it:** I replaced every digit in `event_time` with a placeholder, counted the shapes left, and listed every value that fitted no shape. Every ISO offset is `+00:00`, so there is no mix of time zones.
- **Scale:** 6,329 rows (20%) are not in the main format, 167 of them purchases; 89 are unreadable, 2 of them purchases.
- **Effect on the client's number:** a job that reads one format loses a fifth of the rows. The day-first format is the subtle one: read month-first, 5 March becomes 3 May.
- **What I did about it:** all four formats are read into UTC. The 89 unreadable rows are quarantined with the reason.
- **Residual risk:** this run only covers the 19th, which cannot be a month, so it proves the format is day-first. Days 1 to 12 would not prove it (see Could not verify).

### F-05: The same event can arrive twice, and two different events can share an ID — Severity: High

- **What it is:** 31,324 distinct `event_id` values among 31,657 rows; 328 IDs are repeated. 225 of them are identical copies: every column equal, all inside the same file. The other 103 are collisions: two rows with the same ID but a different time, session, product and usually customer, so they are different events.
- **How I detected it:** I grouped rows on `event_id` and compared every column within each group.
- **Scale:** copies: 230 extra rows, 11 of them purchases. Collisions: 206 rows, 3 of them purchases.
- **Effect on the client's number:** keeping copies counts 11 purchases twice, the error Nana fears most. Removing duplicates by `event_id` alone goes wrong the other way: it deletes 103 real events, 3 of them purchases.
- **What I did about it:** an event is identified by its ID together with its cleaned content, so identical copies collapse to one row and collisions stay as two. The duplicate-safety ADR defines the key.
- **Residual risk:** two genuinely different events with the same ID and identical content in every column would collapse to one. Nothing in the feed can tell them apart.

### F-06: Events arrive late, some by more than a day — Severity: High

- **What it is:** events dated well before the file that carries them. The lateness falls in two groups: up to about 25 minutes, then a gap, then rows a whole number of hours late (2 to 30 hours), as if they were held back and sent later.

  | Late by | Rows | Purchases |
  |---|---:|---:|
  | 0 to 30 s | 30,032 | 853 |
  | 31 s to 2 min | 399 | 9 |
  | 2 to 10 min | 349 | 12 |
  | 10 to 30 min | 578 | 15 |
  | 30 to 60 min | 0 | 0 |
  | 1 to 24 h | 105 | 2 |
  | over 24 h | 26 | 1 |

- **How I detected it:** I compared each event's time with the time in its file's name. No event is dated after its file once the file name's rounding to the second is allowed for.
- **Scale:** 1,457 rows more than 30 seconds late, 39 of them purchases; 26 rows more than a day late.
- **Effect on the client's number:** a scoreboard that closes each minute when the next one starts never counts the 1,457 late rows. The 26 rows more than a day late belong to the previous day, so yesterday's total changes after Finance has seen it.
- **What I did about it:** every late event still lands in the raw table, so daily totals stay exact. The scoreboard keeps each minute open for 30 minutes of late events; the late-data ADR defends that length from this table. In a live test it left out exactly the 16 views that the rule predicts and nothing else, while the raw table kept them: 34,090 views stored and 34,074 on the scoreboard ([reconcile_live_late_events.txt](evidence/reconcile_live_late_events.txt)).
- **Residual risk:** the scoreboard does not show events that arrive more than about 30 minutes late (here the 131 rows an hour or more late, 3 of them purchases); the raw table and daily totals do. Right after a fresh start or a rebuild, the scoreboard can count some very late events that it would otherwise leave out, because Spark judges lateness against the previous batch's watermark. The reconciliation predicts both cases exactly ([reconcile_after_reset.txt](evidence/reconcile_after_reset.txt)).

### F-07: Some prices are junk that looks like a price — Severity: Medium

- **What it is:** apart from the pesewa prices, 200 values are not plain cedi prices: `GHS 240.00` (49), `1,240.00` (41), blank (41), `null` (35) and `N/A` (34). The two that look like prices are the same whatever the product.
- **How I detected it:** I checked each product's price. Every product (9001 to 9026) has one price, and all 30,803 ordinary cedi prices match it.
- **Scale:** 200 rows; 27 of them are cart adds or purchases (20 cart adds, 7 purchases).
- **Effect on the client's number:** stripping the text and commas turns them into GHS 240 and GHS 1,240 whatever was bought, a wrong figure that looks right.
- **What I did about it:** price only matters on cart adds and purchases. 26 of the 27 are quarantined for it; the other one has already failed an earlier rule. On the 173 views the price is not used, so the view still counts.
- **Residual risk:** a wrong price written in the right format, such as `240.00` on a phone, would be accepted. The job does not compare a row's price with the catalog.

### F-08: Quantities of zero or below — Severity: Medium

- **What it is:** 175 rows have a quantity of 0, −1 or −2.
- **How I detected it:** I counted the `quantity` values by event type.
- **Scale:** 145 views, where quantity has no meaning, 22 cart adds and 8 purchases.
- **Effect on the client's number:** a negative purchase quantity reduces revenue and units as if it were a refund, which the feed does not say it is.
- **What I did about it:** cart adds and purchases need a quantity of at least 1, so 30 rows are quarantined. Views keep their count.
- **Residual risk:** if negative quantities are refunds that the web team sends on purpose, they are missing from revenue. The feed has no refund event type to say so.

### F-09: Product IDs that are blank or unknown — Severity: Medium

- **What it is:** 26 products (9001 to 9026) each appear between 1,093 and 1,290 times. The other 221 rows have a blank ID (125) or a five-digit ID seen once or twice (96).
- **How I detected it:** I counted rows per `product_id`.
- **Scale:** 221 rows, 5 of them purchases.
- **Effect on the client's number:** an unknown product cannot be checked against its price or category, so revenue and category totals would include values nothing confirms.
- **What I did about it:** the 26 known products form the catalog table, with the category and price that the feed itself shows for each. 219 rows are quarantined for their product; the other 2 have already failed the event-time rule.
- **Residual risk:** the catalog is inferred from the feed. A genuinely new product is quarantined until it is added (see Could not verify).

### F-10: Files without a header, and files with an extra column — Severity: Low

- **What it is:** 385 files start with the 12-column header, 9 start straight with data, and 6 add a 13th column, `ab_variant` (values `A`, `B` or blank).
- **How I detected it:** I read each file's first line.
- **Scale:** 9 files without a header; 6 files, 477 rows, with `ab_variant`.
- **Effect on the client's number:** a reader that assumes every file has a header treats the first event in each of the 9 files as column names. That loses 9 events and names the columns after their values.
- **What I did about it:** the job checks each file's first line before reading it. `ab_variant` is not needed for the scoreboard and is not stored.
- **Residual risk:** a row with some other number of columns is quarantined as the wrong width, so a new column added by the web team shows up as a jump in quarantine.

### F-11: Rows cut short — Severity: Low

- **What it is:** rows with between 4 and 11 columns instead of 12.
- **How I detected it:** I counted the fields in each row, ignoring commas inside quotes.
- **Scale:** 79 rows, none of them purchases.
- **Effect on the client's number:** the missing columns shift or become blank, so price, currency or city is read from the wrong place, or the job fails on the row.
- **What I did about it:** quarantined, with the raw line kept so it can be loaded again if the web team re-sends it.
- **Residual risk:** none for counts. A short row is never loaded, so a row cut after its last useful column is lost even though it could have been read.

### F-12: Categories spelled differently, or wrong for the product — Severity: Low

- **What it is:** 157 rows spell a category another way (`phones & accessories`, `Phones and accessories`, `PHONES AND ACCESSORIES`, `fashion`, `Groceries ` with a trailing space). Separately, 111 rows name a different category from the one their product appears under every other time.
- **How I detected it:** I compared each row's category with its product's usual one.
- **Scale:** 157 rows with another spelling; 111 rows with the wrong category, 4 of them purchases.
- **Effect on the client's number:** the scoreboard would show extra categories with a handful of events each, and move events between real categories.
- **What I did about it:** the category comes from the product catalog, not from the row, so neither problem reaches the scoreboard. The row's own category is kept in the raw table.
- **Residual risk:** if a product really moved category, the scoreboard keeps showing the old one until the catalog is updated.

### F-13: Cities with a wrong region attached — Severity: Low

- **What it is:** cities such as `Takoradi, Greater Accra` or `Lagos, Greater Accra`; neither Takoradi nor Lagos is in Greater Accra.
- **How I detected it:** I listed every `city` value.
- **Scale:** 72 rows.
- **Effect on the client's number:** no effect on counts or revenue; a city report would show 18 cities instead of 9.
- **What I did about it:** the text before the comma is kept as the city.
- **Residual risk:** none for the scoreboard. The region the row named is not stored.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Blank `customer_id` on 13,354 rows | Looks like lost data on 42% of rows | Shoppers who are not logged in. The share is the same on every kind of event: 42% of full-width rows (13,354 of 31,578) and 42% of purchases (375 of 894), as guest checkout would give. |
| Blank `session_id` on 127 rows | An event with no session | The event still happened, and sessions are not used for counts. |
| City `Lagos` on 3,206 rows | A Nigerian city in a Ghanaian shop's feed | As frequent as each Ghanaian city other than Accra (3,047 to 3,290 rows each; Accra 6,284), on every kind of event. That is the pattern of real orders, not of damage. |
| Prices in `GHp` on 365 rows | Prices 100 times too high | A real unit, converted (F-03). |
| `ab_variant` column on 6 files (477 rows) | An unexpected column | An experiment label, not damage, and not needed (F-10). |
| Sequence numbers start at 2 | Looks like file 1 is missing | No file is missing between 2 and 401; the numbering starts there. |
| Windows line endings in all 400 files | Not the usual Linux format | Every CSV reader handles them. |
| Files named `.events_*.csv.partial` appear in the folder | A half-written file could be read | The generator writes under that hidden name and renames the file when it is complete. The job reads only `events_*.csv`. |

## Could not verify

- **Whether `checkout` is a sale.** The pattern says it is (F-01). Finance's daily total for the same day would confirm it.
- **Day-first dates for days 1 to 12.** The run is dated the 19th, which cannot be a month (F-04). A file from the first 12 days of a month, checked against its file time, would settle it.
- **The real product list.** The catalog's 26 products, prices and categories come from the feed itself (F-09); the business's own list may hold more products or different prices.
- **Whether Kloud Kart delivers to Nigeria.** The `Lagos` rows look like real orders; Nana can confirm.
- **Why some events arrive hours late.** The whole-hour pattern (F-06) suggests events held back somewhere upstream; only the web team can say where.
- **Whether a real re-upload looks like the replay.** The replay sends byte-identical copies under new names (F-02). An incident that also changed the content would need a different defence.
- **Whether blank customers are guests.** The even share across events supports it; the web team can confirm.
