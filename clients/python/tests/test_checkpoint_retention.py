"""Local saves keep only what a resume or the worker's upload still needs."""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from mycelium import Checkpoint

PROTOCOL = "checkpoint-local-files-v1"


class CheckpointRetentionTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        env = patch.dict(os.environ, {"MYCE_CHECKPOINT_PROTOCOL": PROTOCOL})
        env.start()
        self.addCleanup(env.stop)
        self.checkpoint = Checkpoint(self.folder)

    def save(self):
        with self.checkpoint.save_files(expected_bytes=1) as path:
            (path / "state.bin").write_bytes(b"a")

    def sending(self, generation):
        # The worker keeps the exact marker it is publishing.
        marker = json.loads((self.folder / "generation.json").read_bytes())
        self.assertEqual(marker["myce_checkpoint"]["generation"], generation)
        (self.folder / ".myce-sending.json").write_bytes((self.folder / "generation.json").read_bytes())

    def accepted(self, generation):
        (self.folder / ".myce-accepted.json").write_text(json.dumps({"protocol": PROTOCOL, "generation": generation}))

    def kept(self):
        return sorted(int(p.name.removeprefix("generation-")) for p in self.folder.glob("generation-*") if p.is_dir())

    def test_saves_without_a_sending_record_all_stay(self):
        for _ in range(4):
            self.save()
        self.assertEqual(self.kept(), [1, 2, 3, 4])

    def test_slow_upload_keeps_the_save_in_flight(self):
        self.save()
        self.sending(1)
        for _ in range(4):  # Saves land while generation 1 is still uploading.
            self.save()
        self.assertEqual(self.kept(), [1, 4, 5])
        self.accepted(1)
        self.sending(5)
        self.save()
        self.assertEqual(self.kept(), [1, 5, 6])

    def test_unreachable_queue_keeps_the_newest_and_the_accepted(self):
        self.save()
        self.sending(1)
        self.accepted(1)
        for generation in range(2, 8):  # Each publication fails; the worker picks the newest again.
            self.save()
            self.sending(generation)
        self.save()
        self.assertEqual(self.kept(), [1, 7, 8])


if __name__ == "__main__":
    unittest.main()
