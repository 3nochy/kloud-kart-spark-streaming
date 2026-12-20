"""Checks of when the freshness alert fires, reminds, stays quiet and resolves.

    docker compose exec spark python3 -m unittest discover \
        -s /opt/kloudkart/jobs/tests -t /opt/kloudkart/jobs -p 'test_freshness*.py'
"""

import os
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

import freshness_alert as alert

NOW = datetime(2026, 12, 19, 22, 44, 3, tzinfo=timezone.utc)
FIRED = NOW - timedelta(minutes=5)


def open_incident(notified_minutes_ago):
    """An open incident row as the alerter reads it: id, fired, worst lag, last emailed."""
    return (1, FIRED, 45.0, NOW - timedelta(minutes=notified_minutes_ago))


class NextActionTest(unittest.TestCase):
    def test_first_stale_check_fires(self):
        self.assertEqual(alert.next_action(True, None, NOW, 0), ("fire", 0))

    def test_stale_again_soon_after_sends_nothing(self):
        self.assertEqual(alert.next_action(True, open_incident(1), NOW, 0), ("hold", 0))

    def test_still_stale_after_the_reminder_interval_reminds_once(self):
        incident = open_incident(alert.REMINDER_MINUTES)
        self.assertEqual(alert.next_action(True, incident, NOW, 0), ("remind", 0))

    def test_fresh_with_nothing_open_does_nothing(self):
        self.assertEqual(alert.next_action(False, None, NOW, 0), ("none", 0))

    def test_resolves_only_after_enough_healthy_checks_in_a_row(self):
        streak, actions = 0, []
        for _ in range(alert.HEALTHY_CHECKS_TO_RESOLVE):
            action, streak = alert.next_action(False, open_incident(1), NOW, streak)
            actions.append(action)
        self.assertEqual(actions, ["wait"] * (alert.HEALTHY_CHECKS_TO_RESOLVE - 1) + ["resolve"])

    def test_a_stale_check_restarts_the_healthy_count(self):
        _, streak = alert.next_action(False, open_incident(1), NOW, 0)
        _, streak = alert.next_action(True, open_incident(1), NOW, streak)
        self.assertEqual(alert.next_action(False, open_incident(1), NOW, streak), ("wait", 1))


class DatabaseOutageTest(unittest.TestCase):
    def test_an_outage_within_the_target_sends_nothing(self):
        failing_since = NOW - timedelta(seconds=alert.FRESHNESS_TARGET_SECONDS)
        self.assertFalse(alert.database_outage_due(failing_since, NOW))

    def test_an_outage_past_the_target_is_reported(self):
        failing_since = NOW - timedelta(seconds=alert.FRESHNESS_TARGET_SECONDS + 1)
        self.assertTrue(alert.database_outage_due(failing_since, NOW))


class WaitingFilesTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.landing = Path(self.folder.name)

    def tearDown(self):
        self.folder.cleanup()

    def land(self, name, seconds_ago):
        path = self.landing / name
        path.write_text("event_id\n")
        stamp = time.time() - seconds_ago
        os.utime(path, (stamp, stamp))

    def test_reports_unloaded_feed_files_with_their_age(self):
        self.land("events_000002_20261219T224327.csv", 40)
        self.land("events_000003_20261219T224330.csv", 37)
        waiting = alert.waiting_files(self.landing, {"events_000003_20261219T224330.csv"},
                                      datetime.now(timezone.utc))
        self.assertEqual([name for name, _ in waiting], ["events_000002_20261219T224327.csv"])
        self.assertAlmostEqual(waiting[0][1], 40, delta=2)

    def test_ignores_partial_files_and_files_past_the_lookback(self):
        self.land(".events_000004_20261219T224333.csv.partial", 60)
        self.land("events_000001_20261218T224327.csv",
                  alert.LOOKBACK.total_seconds() + 60)
        self.assertEqual(alert.waiting_files(self.landing, set(), datetime.now(timezone.utc)), [])


if __name__ == "__main__":
    unittest.main()
