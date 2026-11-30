"""Measure save cadence with a payload-side fake monotonic clock."""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from mycelium import Checkpoint


class CheckpointScheduleTests(unittest.TestCase):
    def measure(self, duration, interruption):
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {
            "MYCE_CHECKPOINT_PROTOCOL": "checkpoint-local-files-v1",
            "MYCE_CHECKPOINT_INTERRUPTION_SECONDS": str(interruption),
        }), patch("mycelium.checkpoint.time.monotonic") as now:
            now.return_value = 100
            checkpoint = Checkpoint(folder)
            self.assertTrue(checkpoint.due(), "measure a first save at the first safe boundary")
            with checkpoint.save_files(expected_bytes=1) as path:
                now.return_value += duration
                (path / "state.bin").write_bytes(b"a")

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

    def test_more_interruptions_trigger_earlier_saves(self):
        self.assertEqual(self.measure(duration=2, interruption=4), (4, 4))
        self.assertEqual(self.measure(duration=2, interruption=16), (8, 8))

    def test_expensive_saves_increase_the_interval(self):
        self.assertEqual(self.measure(duration=2, interruption=4), (4, 4))
        self.assertEqual(self.measure(duration=8, interruption=4), (8, 8))

    def test_interval_cannot_be_shorter_than_a_save(self):
        self.assertEqual(self.measure(duration=16, interruption=0.5), (16, 16))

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
