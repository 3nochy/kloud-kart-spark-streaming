"""cart_conversion_watch (sql/03_cart_conversion.sql) against scoreboard minutes with known counts.

Needs the database, so it runs inside the spark container, which has the connection
settings. The minutes are dated 2099, so they become the view's latest data, and they
are inserted in a transaction that is always rolled back: the real tables never change.
"""

import os
import unittest
from datetime import datetime, timedelta, timezone

try:
    import psycopg
    from psycopg.rows import dict_row
except ImportError:  # the test runner on the host has no database driver
    psycopg = None

AS_OF = datetime(2099, 1, 1, 12, 0, tzinfo=timezone.utc)
RECENT_MINUTES = 15
USUAL_MINUTES = 120
# Most categories below add 4 to cart and buy 1 each minute: a 25% rate.
CART_ADDS_PER_MINUTE = 4


def minutes_before(as_of, count):
    """The window starts of the `count` minutes that end at as_of, oldest first."""
    return [as_of - timedelta(minutes=offset) for offset in range(count, 0, -1)]


@unittest.skipUnless(psycopg and os.environ.get("PGHOST"), "needs the database")
class CartConversionWatchTest(unittest.TestCase):

    def setUp(self):
        self.connection = psycopg.connect()
        self.addCleanup(self.connection.close)
        self.addCleanup(self.connection.rollback)

    def add_minutes(self, category, starts, cart_adds, purchases):
        self.connection.cursor().executemany(
            "INSERT INTO category_scoreboard (window_start, window_end, category, views, "
            "cart_adds, purchases) VALUES (%s, %s, %s, 0, %s, %s)",
            [(start, start + timedelta(minutes=1), category, cart_adds, purchases)
             for start in starts])

    def add_category(self, category, usual, recent):
        """usual and recent are (cart adds, purchases) per minute."""
        recent_start = AS_OF - timedelta(minutes=RECENT_MINUTES)
        self.add_minutes(category, minutes_before(recent_start, USUAL_MINUTES), *usual)
        self.add_minutes(category, minutes_before(AS_OF, RECENT_MINUTES), *recent)

    def watch(self):
        """The view's rows by category, each a dict of its columns."""
        cursor = self.connection.cursor(row_factory=dict_row)
        return {row["category"]: row
                for row in cursor.execute("SELECT * FROM cart_conversion_watch")}

    def test_flags_a_category_whose_carts_stop_converting(self):
        self.add_category("Test falling", usual=(CART_ADDS_PER_MINUTE, 1),
                          recent=(CART_ADDS_PER_MINUTE, 0))
        row = self.watch()["Test falling"]
        self.assertEqual(row["as_of"], AS_OF)
        self.assertEqual(row["recent_cart_adds"], CART_ADDS_PER_MINUTE * RECENT_MINUTES)
        self.assertEqual(row["recent_purchases"], 0)
        self.assertEqual(float(row["recent_rate_pct"]), 0.0)
        self.assertEqual(float(row["usual_rate_pct"]), 25.0)
        self.assertEqual(row["status"], "carts not converting")

    def test_steady_rate_is_normal(self):
        self.add_category("Test steady", usual=(CART_ADDS_PER_MINUTE, 1),
                          recent=(CART_ADDS_PER_MINUTE, 1))
        self.assertEqual(self.watch()["Test steady"]["status"], "normal")

    def test_a_dip_above_half_the_usual_rate_is_not_flagged(self):
        # a purchase in each odd minute from 11:45 to 11:59 is 8 of 60 cart adds, 13.3%:
        # above half of the usual 25%, and the flag needs a fall below half
        self.add_category("Test dipping", usual=(CART_ADDS_PER_MINUTE, 1),
                          recent=(CART_ADDS_PER_MINUTE, 0))
        self.connection.execute(
            "UPDATE category_scoreboard SET purchases = 1 WHERE category = 'Test dipping' "
            "AND window_start >= %s AND mod(extract(minute FROM window_start)::int, 2) = 1",
            (AS_OF - timedelta(minutes=RECENT_MINUTES),))
        row = self.watch()["Test dipping"]
        self.assertEqual(row["recent_purchases"], 8)
        self.assertEqual(row["status"], "normal")

    def test_too_few_cart_adds_are_not_judged(self):
        # 1 cart add a minute is 15 in the recent span, under the view's minimum of 30
        self.add_category("Test quiet", usual=(CART_ADDS_PER_MINUTE, 1), recent=(1, 0))
        self.assertEqual(self.watch()["Test quiet"]["status"], "too few cart adds to judge")

    def test_older_minutes_are_left_out(self):
        self.add_category("Test window", usual=(CART_ADDS_PER_MINUTE, 1),
                          recent=(CART_ADDS_PER_MINUTE, 1))
        # a busy minute before the 2-hour span must not change the usual rate
        self.add_minutes("Test window", [AS_OF - timedelta(minutes=RECENT_MINUTES + 200)],
                         1000, 0)
        self.assertEqual(float(self.watch()["Test window"]["usual_rate_pct"]), 25.0)


if __name__ == "__main__":
    unittest.main()
