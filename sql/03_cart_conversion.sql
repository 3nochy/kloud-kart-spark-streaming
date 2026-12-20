-- Cart-to-purchase watch: the improvement beyond the brief (improvement.md).
--
-- For each category, compares purchases per cart add over the latest 15 minutes
-- with the same category's rate over the 2 hours before them, and flags a
-- category whose shoppers are adding to cart but not buying: last month's phone
-- accessories flash sale, seen while the sale is still running.
--
-- It reads only category_scoreboard, so it inherits the scoreboard's duplicate
-- safety (decisions/ADR-003-duplicate-safety.md). "Now" is the end of the latest
-- scoreboard minute, not the clock, so the view still describes the latest data
-- when the feed pauses; the freshness alert reports a stopped feed.
--
-- Apply after 01_tables.sql:
--   docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
--       -v ON_ERROR_STOP=1' < sql/03_cart_conversion.sql

CREATE OR REPLACE VIEW cart_conversion_watch AS
WITH settings AS (
    SELECT
        max(window_end)          AS as_of,
        interval '15 minutes'    AS recent_span,
        interval '2 hours'       AS usual_span,
        -- Below this many cart adds a rate swings too much to judge: with 30, one
        -- purchase more or less moves it by more than 3 points.
        30                       AS min_cart_adds,
        -- Flag when the recent rate falls below half the category's usual rate;
        -- improvement.md sets this from the spread measured on normal traffic.
        0.5                      AS alert_ratio
    FROM category_scoreboard
),
totals AS (
    SELECT
        b.category,
        sum(b.cart_adds) FILTER (WHERE b.window_start >= s.as_of - s.recent_span)  AS recent_cart_adds,
        sum(b.purchases) FILTER (WHERE b.window_start >= s.as_of - s.recent_span)  AS recent_purchases,
        sum(b.cart_adds) FILTER (WHERE b.window_start < s.as_of - s.recent_span)   AS usual_cart_adds,
        sum(b.purchases) FILTER (WHERE b.window_start < s.as_of - s.recent_span)   AS usual_purchases
    FROM category_scoreboard AS b
    CROSS JOIN settings AS s
    WHERE b.window_start >= s.as_of - s.recent_span - s.usual_span
    GROUP BY b.category
),
rates AS (
    SELECT
        t.*,
        round(100.0 * t.recent_purchases / nullif(t.recent_cart_adds, 0), 1) AS recent_rate_pct,
        round(100.0 * t.usual_purchases / nullif(t.usual_cart_adds, 0), 1)   AS usual_rate_pct
    FROM totals AS t
)
SELECT
    s.as_of,
    r.category,
    coalesce(r.recent_cart_adds, 0)  AS recent_cart_adds,
    coalesce(r.recent_purchases, 0)  AS recent_purchases,
    r.recent_rate_pct,
    r.usual_rate_pct,
    CASE
        WHEN coalesce(r.recent_cart_adds, 0) < s.min_cart_adds
          OR coalesce(r.usual_cart_adds, 0) < s.min_cart_adds THEN 'too few cart adds to judge'
        WHEN r.recent_rate_pct < r.usual_rate_pct * s.alert_ratio THEN 'carts not converting'
        ELSE 'normal'
    END AS status
FROM rates AS r
CROSS JOIN settings AS s;
