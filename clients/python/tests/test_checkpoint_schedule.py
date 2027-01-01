"""Measure save cadence with a payload-side fake monotonic clock."""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from mycelium import Checkpoint


class CheckpointScheduleTests(unittest.TestCase):
    def measure(self, duration, interruption, payload=b"a"):
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {
            "MYCE_CHECKPOINT_PROTOCOL": "checkpoint-local-files-v1",
            "MYCE_CHECKPOINT_INTERRUPTION_SECONDS": str(interruption),
        }), patch("mycelium.checkpoint.time.monotonic") as now:
            now.return_value = 100
            checkpoint = Checkpoint(folder)
            self.assertTrue(checkpoint.due(), "measure a first save at the first safe boundary")
            with checkpoint.save_files(expected_bytes=1) as path:
                now.return_value += duration
                (path / "state.bin").write_bytes(payload)

            marker = json.loads(Path(folder, "generation.json").read_bytes())
            self.assertEqual(marker["myce_checkpoint"]["save_seconds"], duration)
            finished = now.return_value
            restarted = Checkpoint(folder)
            return self.first_due_second(checkpoint, finished, now), self.first_due_second(restarted, finished, now)

    def first_due_second(self, checkpoint, finished, now):
        for elapsed in range(100):
            now.return_value = finished + elapsed
            if checkpoint.due():
                return elapsed
        self.fail("checkpoint never became due")

    def test_save_interval(self):
        for duration, interruption, expected in (
            (2, 4, 4),
            (2, 16, 8),  # Fewer interruptions let the payload save less often.
            (8, 4, 8),  # A more expensive save lengthens the interval.
            (16, 0.5, 16),  # An interval cannot be shorter than a save.
        ):
            with self.subTest(duration=duration, interruption=interruption):
                self.assertEqual(self.measure(duration, interruption), (expected, expected))

    @patch("mycelium.checkpoint._CHECKPOINT_REFERENCE_BYTES_PER_SECOND", 1)
    def test_file_size_increases_interval_even_after_restore(self):
        # Tiny files at a scaled reference rate exercise the same scheduling
        # path, including the size from an older manifest on restart.
        self.assertEqual(self.measure(2, 16, b"12345678"), (16, 16))

    @patch("mycelium.checkpoint._CHECKPOINT_REFERENCE_BYTES_PER_SECOND", 1)
    def test_explicit_save_does_not_wait_until_due(self):
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {
            "MYCE_CHECKPOINT_PROTOCOL": "checkpoint-local-files-v1",
        }), patch("mycelium.checkpoint.time.monotonic", return_value=100):
            checkpoint = Checkpoint(folder)
            checkpoint.save({"step": 1})
            self.assertFalse(checkpoint.due())
            checkpoint.save({"step": 2})
            self.assertEqual(checkpoint.load(), {"step": 2})

    def test_resume_uses_the_destination_rate(self):
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {
            "MYCE_CHECKPOINT_PROTOCOL": "checkpoint-local-files-v1",
            "MYCE_CHECKPOINT_INTERRUPTION_SECONDS": "16",
        }), patch("mycelium.checkpoint.time.monotonic") as now:
            now.return_value = 100
            source = Checkpoint(folder)
            with source.save_files(expected_bytes=1) as path:
                now.return_value += 2
                (path / "state.bin").write_bytes(b"a")
            with patch.dict(os.environ, {"MYCE_CHECKPOINT_INTERRUPTION_SECONDS": "4"}):
                destination = Checkpoint(folder)
                self.assertEqual(self.first_due_second(destination, 102, now), 4)
