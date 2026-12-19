"""Checks of the feed rules against hand-written lines, one finding at a time.

    docker compose exec spark sh -c \
        'PYTHONPATH=$(ls /opt/spark/python/lib/*.zip | tr "\n" ":") \
         python3 -W ignore::ResourceWarning -m unittest discover \
             -s /opt/kloudkart/jobs/tests -t /opt/kloudkart/jobs'
"""

import unittest
from datetime import datetime
from decimal import Decimal

from pyspark.sql import SparkSession

import feed_rules

HEADER = ",".join(feed_rules.FEED_COLUMNS)
LANDED = datetime(2026, 12, 19, 10, 41, 1)
CATALOG = [("9001", "Phones and Accessories"), ("9022", "Groceries")]


def line(event_time="2026-12-19 10:40:51", event_type="purchase", product="9001",
         quantity="1", price="2458.68", currency="GHS", event_id="e-18d8173b6f6f3",
         city="Accra", category="Phones and Accessories"):
    return (f"{event_id},{event_time},s-101da20cf6,c-108686,{product},{category},"
            f"{event_type},{quantity},{price},{currency},ios,{city}")


class FeedRulesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.catalog = cls.spark.createDataFrame(CATALOG, "product_id STRING, category STRING")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def clean(self, *lines):
        frame = self.spark.createDataFrame(
            [(text, "events_000002_20261219T104101.csv", LANDED) for text in lines],
            "raw_line STRING, source_file STRING, file_landed_at TIMESTAMP")
        return feed_rules.clean_feed(frame, self.catalog).collect()

    def only(self, text):
        (row,) = self.clean(text)
        return row

    def test_header_line_is_flagged_and_never_quarantined(self):
        row = self.only(HEADER)
        self.assertTrue(row.is_header)
        self.assertIsNone(row.reason)

    def test_the_four_time_formats_give_the_same_instant(self):
        times = ["2026-12-19 10:40:00", "2026-12-19T10:40:00+00:00", "1797676800000",
                 "19/12/2026 10:40"]
        rows = self.clean(*[line(event_time=value) for value in times])
        self.assertEqual({row.event_time for row in rows}, {datetime(2026, 12, 19, 10, 40)})

    def test_iso_offsets_are_converted_to_utc(self):
        row = self.only(line(event_time="2026-12-19T11:40:00+01:00"))
        self.assertEqual(row.event_time, datetime(2026, 12, 19, 10, 40))

    def test_impossible_times_are_quarantined(self):
        for value in ["0000-00-00 00:00:00", "2026-13-45 99:99:99", "", "not_a_date"]:
            with self.subTest(value=value):
                self.assertEqual(self.only(line(event_time=value)).reason,
                                 feed_rules.REASON_EVENT_TIME)

    def test_every_purchase_spelling_including_checkout_is_a_purchase(self):
        rows = self.clean(*[line(event_type=value)
                            for value in ["purchase", "PURCHASE", "Purchase", "checkout"]])
        self.assertEqual({row.event_type for row in rows}, {"purchase"})

    def test_unknown_event_type_is_quarantined(self):
        self.assertEqual(self.only(line(event_type="refund")).reason,
                         feed_rules.REASON_EVENT_TYPE)

    def test_pesewa_prices_are_converted_to_cedis(self):
        row = self.only(line(product="9022", price="4209", currency="GHp", category="Groceries"))
        self.assertEqual(row.unit_price_ghs, Decimal("42.09"))
        self.assertIsNone(row.reason)

    def test_junk_price_is_quarantined_on_a_purchase_but_not_on_a_view(self):
        purchase = self.only(line(price='"1,240.00"'))
        view = self.only(line(price="GHS 240.00", event_type="view"))
        self.assertEqual(purchase.reason, feed_rules.REASON_PRICE)
        self.assertIsNone(view.reason)
        self.assertIsNone(view.unit_price_ghs)

    def test_quantity_below_one_is_quarantined_on_a_cart_add_but_not_on_a_view(self):
        cart = self.only(line(event_type="add_to_cart", quantity="-1"))
        view = self.only(line(event_type="view", quantity="0"))
        self.assertEqual(cart.reason, feed_rules.REASON_QUANTITY)
        self.assertIsNone(view.reason)

    def test_unknown_or_blank_product_is_quarantined(self):
        for product in ["55670", ""]:
            with self.subTest(product=product):
                self.assertEqual(self.only(line(product=product)).reason,
                                 feed_rules.REASON_PRODUCT)

    def test_short_row_is_quarantined_with_its_raw_line(self):
        text = "e-d401764b4ad9f,2026-12-19 10:41:20,s-9b3f3e5d55,,9026,Groceries,view,1,193.45"
        row = self.only(text)
        self.assertEqual(row.reason, feed_rules.REASON_WIDTH)
        self.assertEqual(row.raw_line, text)

    def test_ab_variant_thirteenth_column_is_accepted(self):
        self.assertIsNone(self.only(line() + ",B").reason)

    def test_blank_event_id_is_quarantined(self):
        self.assertEqual(self.only(line(event_id="")).reason, feed_rules.REASON_EVENT_ID)

    def test_category_comes_from_the_product_not_the_row(self):
        row = self.only(line(category="fashion"))
        self.assertEqual(row.category, "Phones and Accessories")
        self.assertEqual(row.feed_category, "fashion")

    def test_quoted_city_keeps_only_the_city(self):
        row = self.only(line(city='"Takoradi, Greater Accra"'))
        self.assertEqual(row.city, "Takoradi")
        self.assertIsNone(row.reason)

    def test_identical_copies_share_a_key(self):
        first, second = self.clean(line(), line())
        self.assertEqual(first.event_key, second.event_key)

    def test_a_copy_in_another_time_format_shares_the_key(self):
        first, second = self.clean(line(event_time="2026-12-19 10:40:00"),
                                   line(event_time="1797676800000"))
        self.assertEqual(first.event_key, second.event_key)

    def test_different_events_with_the_same_id_keep_separate_keys(self):
        first, second = self.clean(line(), line(product="9022", category="Groceries",
                                                price="42.09"))
        self.assertNotEqual(first.event_key, second.event_key)


if __name__ == "__main__":
    unittest.main()
