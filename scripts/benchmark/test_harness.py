"""Small offline checks for the benchmark, without Docker or real fixtures."""

import hashlib
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

# Prevent the benchmark module from changing the test runner's signal handler.
with patch.dict(os.environ, BENCH_DIR="."), patch("signal.signal"):
    from run import disk_busy, stop_for_io
    from workloads import FOOTER, HEADER, MultipartFile, processing_overlap


class WorkstationChecks(TestCase):
    def test_busy_fraction_uses_busiest_physical_disk(self):
        start = (100, {"a": 100, "b": 200})
        self.assertEqual(disk_busy(start, (105, {"a": 200, "b": 700})), 10)
        self.assertIsNone(disk_busy(start, (105, {"a": 100})))
        self.assertIsNone(disk_busy(start, (105, {"a": 30, "b": 700})))
        self.assertIsNone(disk_busy((0, {}), (5, {})))

    def test_elevated_host_waits_require_independent_evidence(self):
        self.assertFalse(stop_for_io(9, 6, 0, 18, 4))
        for desktop, db, busy in (
            (None, 18, 4),
            (0, None, 4),
            (0, 18, None),
            (1, 18, 4),
            (0, 3, 4),
            (0, 18, 40),
        ):
            with self.subTest(desktop=desktop, db=db, busy=busy):
                self.assertTrue(stop_for_io(9, 6, desktop, db, busy))

    def test_severe_stalls_override_database_activity(self):
        self.assertTrue(stop_for_io(17, 2, 0, 30, 1))
        self.assertTrue(stop_for_io(1, 0, 4, 30, 1))
        self.assertTrue(stop_for_io(1, 0, 0, 30, 81))
        self.assertTrue(stop_for_io(6, 6, 0, 1, 1))
        self.assertFalse(stop_for_io(1, 0, 0, 0, 1))


class MeasurementChecks(TestCase):
    def test_slot_handoff_does_not_count_as_three_workers(self):
        def interval(start, end):
            return {
                "startedAt": f"2026-01-01T00:00:0{start}Z",
                "finishedAt": f"2026-01-01T00:00:0{end}Z",
            }

        jobs = [interval(1, 4), interval(2, 6), interval(4, 8)]
        self.assertEqual(processing_overlap(jobs), 2)
        self.assertEqual(processing_overlap(jobs + [interval(3, 5)]), 3)

    def test_streamed_upload_matches_original_file(self):
        # Cross a 256 KiB read boundary inside a record.
        body = b"field1,field2\n" + b"ab,cd\n" * 50_000
        with TemporaryDirectory() as temp:
            path = Path(temp) / "synthetic.csv"
            path.write_bytes(body)
            file = MultipartFile(path)
            self.assertEqual(file.rows, 50_000)
            self.assertEqual(file.sha256, hashlib.sha256(body).hexdigest())
            self.assertEqual(b"".join(file), HEADER + body + FOOTER)
            self.assertEqual(len(file), len(HEADER) + len(body) + len(FOOTER))
