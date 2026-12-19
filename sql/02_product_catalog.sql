-- The product catalog: each product's category and price in cedis.
--
-- Kloud Kart's product list was not supplied with the feed, so these values
-- come from the feed itself: each product's category and price as they appear
-- on all but a handful of its rows, listed under "Catalog inferred from the
-- feed" in evidence/feed_profile_cohort_1.txt. All 30,803 ordinary cedi prices
-- match them. A product not listed here is quarantined until it is added.
--
--   docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1' \
--       < sql/02_product_catalog.sql

INSERT INTO product_catalog (product_id, category, unit_price_ghs) VALUES
    ('9001', 'Phones and Accessories', 2458.68),
    ('9002', 'Phones and Accessories', 176.73),
    ('9003', 'Phones and Accessories', 680.72),
    ('9004', 'Phones and Accessories', 1221.25),
    ('9005', 'Phones and Accessories', 2215.37),
    ('9006', 'Phones and Accessories', 1756.71),
    ('9007', 'Phones and Accessories', 1033.50),
    ('9008', 'Phones and Accessories', 2702.68),
    ('9009', 'Appliances', 2245.47),
    ('9010', 'Appliances', 1987.63),
    ('9011', 'Appliances', 5386.81),
    ('9012', 'Appliances', 5647.11),
    ('9013', 'Appliances', 6083.35),
    ('9014', 'Appliances', 2435.47),
    ('9015', 'Fashion', 332.13),
    ('9016', 'Fashion', 293.61),
    ('9017', 'Fashion', 274.83),
    ('9018', 'Fashion', 466.18),
    ('9019', 'Fashion', 299.11),
    ('9020', 'Fashion', 171.18),
    ('9021', 'Groceries', 115.93),
    ('9022', 'Groceries', 42.09),
    ('9023', 'Groceries', 283.55),
    ('9024', 'Groceries', 254.35),
    ('9025', 'Groceries', 300.94),
    ('9026', 'Groceries', 193.45)
ON CONFLICT (product_id) DO UPDATE
    SET category = EXCLUDED.category, unit_price_ghs = EXCLUDED.unit_price_ghs;
