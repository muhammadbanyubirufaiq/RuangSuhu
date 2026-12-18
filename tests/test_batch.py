"""Unit checks for incremental refresh, independent of PostgreSQL."""
import unittest
from datetime import datetime, timezone
from ruangsuhu.sensor_batch import changes

class BatchTests(unittest.TestCase):
    def setUp(self):
        self.start = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)
        self.key = ("R101", self.start)
        self.rows = [(*self.key, 1, 24.), (*self.key, 2, 26.)]
        pending, _ = changes(self.rows, {})
        self.previous = {self.key: pending[0][2]}

    def test_skip_unchanged(self):
        self.assertEqual(changes(self.rows, self.previous), ([], set()))

    def test_late_reading_replaces_entire_group(self):
        pending, removed = changes(self.rows+[(*self.key, 3, 28.)], self.previous)
        self.assertEqual([r[3] for r in pending], [24.,26.,28.])
        self.assertFalse(removed)

    def test_last_valid_is_retracted(self):
        self.assertEqual(changes([], self.previous), ([], {self.key}))

    def test_other_room_only(self):
        pending, _ = changes(self.rows+[("R102",self.start,4,23.)],self.previous)
        self.assertEqual([r[0] for r in pending], ["R102"])
