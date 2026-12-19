-- Tables the streaming job writes. Safe to run again: nothing here drops data.
--
--   docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1' \
--       < sql/01_tables.sql

-- The 26 products the feed sells; loaded by 02_product_catalog.sql. A row's
-- product decides its category on the scoreboard (data_findings.md, finding 11).
CREATE TABLE IF NOT EXISTS product_catalog (
    product_id      text          PRIMARY KEY,
    category        text          NOT NULL,
    unit_price_ghs  numeric(12, 2) NOT NULL CHECK (unit_price_ghs > 0)
);

-- One row per distinct shopper event. event_key is a SHA-256 of the event's ID
-- and its cleaned content, so an identical copy or a re-uploaded file maps to
-- the same key and ON CONFLICT DO NOTHING drops it, while two different events
-- that share an event_id keep separate keys (data_findings.md, finding 4).
CREATE TABLE IF NOT EXISTS shopper_events (
    event_key       char(64)      PRIMARY KEY,
    event_id        text          NOT NULL,
    event_time      timestamptz   NOT NULL,
    session_id      text,
    customer_id     text,
    product_id      text          NOT NULL REFERENCES product_catalog,
    category        text          NOT NULL,
    feed_category   text,
    event_type      text          NOT NULL CHECK (event_type IN ('view', 'cart_add', 'purchase')),
    quantity        integer,
    unit_price_ghs  numeric(12, 2),
    device          text,
    city            text,
    source_file     text          NOT NULL,
    loaded_at       timestamptz   NOT NULL DEFAULT clock_timestamp(),
    -- Quantity and price are only checked once a shopper commits to an item
    -- (data_findings.md, findings 6 and 7); on a view they are not used.
    CONSTRAINT committed_events_are_priced CHECK (
        event_type = 'view' OR (quantity >= 1 AND unit_price_ghs IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS shopper_events_event_time ON shopper_events (event_time);

-- Rows the job could not trust, kept whole so they can be corrected and replayed.
-- Keyed on the raw line, so a re-uploaded bad row is stored once.
CREATE TABLE IF NOT EXISTS quarantined_rows (
    quarantine_key  char(64)      PRIMARY KEY,
    raw_line        text          NOT NULL,
    reason          text          NOT NULL,
    source_file     text          NOT NULL,
    quarantined_at  timestamptz   NOT NULL DEFAULT clock_timestamp()
);

-- One row per landed file, written in the same transaction as the file's
-- events, so loaded_at is when they became queryable. loaded_at minus
-- file_landed_at is the landed-to-queryable time in latency_report.md.
CREATE TABLE IF NOT EXISTS ingested_files (
    source_file     text          PRIMARY KEY,
    file_landed_at  timestamptz   NOT NULL,
    batch_id        bigint        NOT NULL,
    rows_read       integer       NOT NULL CHECK (rows_read >= 0),
    loaded_at       timestamptz   NOT NULL DEFAULT clock_timestamp()
);

-- Live counts per category and minute, from the scoreboard query. Each write
-- replaces a minute's counts with Spark's running totals, so writing the same
-- batch twice leaves the same numbers.
CREATE TABLE IF NOT EXISTS category_scoreboard (
    window_start    timestamptz   NOT NULL,
    window_end      timestamptz   NOT NULL,
    category        text          NOT NULL,
    views           integer       NOT NULL CHECK (views >= 0),
    cart_adds       integer       NOT NULL CHECK (cart_adds >= 0),
    purchases       integer       NOT NULL CHECK (purchases >= 0),
    updated_at      timestamptz   NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (window_start, category)
);

-- Exact daily totals from the raw events, the figures to compare with Finance.
-- Kloud Kart trades in Ghana, which keeps UTC all year, so the UTC date is the
-- trading day.
CREATE OR REPLACE VIEW daily_category_totals AS
SELECT
    (event_time AT TIME ZONE 'UTC')::date                         AS trading_day,
    category,
    count(*) FILTER (WHERE event_type = 'view')                  AS views,
    count(*) FILTER (WHERE event_type = 'cart_add')              AS cart_adds,
    count(*) FILTER (WHERE event_type = 'purchase')              AS purchases,
    coalesce(sum(quantity) FILTER (WHERE event_type = 'purchase'), 0)
                                                                  AS units_purchased,
    coalesce(sum(quantity * unit_price_ghs) FILTER (WHERE event_type = 'purchase'), 0)
                                                                  AS revenue_ghs
FROM shopper_events
GROUP BY 1, 2;

-- One row per micro-batch of each query, from Spark's progress reports. The
-- scoreboard's watermark per batch is what reconcile.py needs to prove which
-- late events the scoreboard was right to leave out; Spark's own copy is
-- deleted after 100 batches.
CREATE TABLE IF NOT EXISTS stream_progress (
    query_name        text          NOT NULL,
    batch_id          bigint        NOT NULL,
    batch_started_at  timestamptz   NOT NULL,
    watermark         timestamptz,
    input_rows        bigint        NOT NULL CHECK (input_rows >= 0),
    duration_ms       bigint        NOT NULL CHECK (duration_ms >= 0),
    PRIMARY KEY (query_name, batch_id)
);

-- One row per freshness incident, written by jobs/freshness_alert.py. Keeping
-- the state here means a restarted alerter neither repeats nor forgets an
-- open alert, and the history gives the post-mortem its timestamps.
CREATE TABLE IF NOT EXISTS freshness_alerts (
    alert_id           bigserial     PRIMARY KEY,
    fired_at           timestamptz   NOT NULL,
    resolved_at        timestamptz,
    worst_lag_seconds  numeric(9, 1) NOT NULL CHECK (worst_lag_seconds > 0),
    last_notified_at   timestamptz   NOT NULL
);

-- At most one incident is open at a time.
CREATE UNIQUE INDEX IF NOT EXISTS freshness_alerts_one_open
    ON freshness_alerts ((resolved_at IS NULL)) WHERE resolved_at IS NULL;
