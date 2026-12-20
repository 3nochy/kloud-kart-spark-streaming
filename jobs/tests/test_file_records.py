"""The per-file load record (ingested_files) when a file is read again or arrives in parts.

Needs the database, so it runs inside the spark container, which has the connection
settings. Every row is written in a transaction that is always rolled back: the real
table never changes.
"""

import os
import unittest
from datetime import datetime, timezone

try:
    import psycopg
except ImportError:  # the test runner on the host has no database driver
    psycopg = None
else:
    from postgres_sink import FOLDER_FILE_RECORD, TOPIC_FILE_RECORD

# Dated 2099 so it can never clash with a real feed file.
FILE = "events_999999_20991231T000000.csv"
LANDED = datetime(2099, 12, 31, tzinfo=timezone.utc)
ROWS = 80


@unittest.skipUnless(psycopg and os.environ.get("PGHOST"), "needs the database")
class FileRecordTest(unittest.TestCase):

    def setUp(self):
        self.connection = psycopg.connect()
        self.addCleanup(self.connection.close)
        self.addCleanup(self.connection.rollback)

    def record(self, statement, rows, batch_id):
        self.connection.execute(statement, (FILE, LANDED, rows, batch_id))

    def rows_read(self):
        return self.connection.execute(
            "SELECT rows_read FROM ingested_files WHERE source_file = %s", (FILE,)).fetchone()[0]

    def test_a_folder_file_read_again_under_a_new_batch_keeps_its_count(self):
        # what a lost events checkpoint does: every file is read again from batch 0
        self.record(FOLDER_FILE_RECORD, ROWS, batch_id=400)
        self.record(FOLDER_FILE_RECORD, ROWS, batch_id=0)
        self.assertEqual(self.rows_read(), ROWS)

    def test_a_topic_file_split_across_two_batches_counts_both_parts(self):
        self.record(TOPIC_FILE_RECORD, 30, batch_id=5)
        self.record(TOPIC_FILE_RECORD, ROWS - 30, batch_id=6)
        self.assertEqual(self.rows_read(), ROWS)

    def test_a_topic_batch_replayed_after_a_crash_changes_nothing(self):
        self.record(TOPIC_FILE_RECORD, ROWS, batch_id=5)
        self.record(TOPIC_FILE_RECORD, ROWS, batch_id=5)
        self.assertEqual(self.rows_read(), ROWS)


if __name__ == "__main__":
    unittest.main()
