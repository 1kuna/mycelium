import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from finalize import finalize


class FinalizeTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        for role in ("queue", "worker"):
            self.write(f".v7-cutover/r6.77/{role}/kept", b"")
            self.write(f"{role}/state/.myce-format", b"v3\n")
            self.write(f"{role}/v7/current", b"live")
        self.write("queue/state/myce.db.lock", b"")
        self.write("queue/state/myce.db", b"old")
        self.write("worker/state/worker.lock", b"")
        self.write("worker/state/job-files/result", b"old")
        self.write("worker/v7.rolledback-20261208T182959Z/attempt", b"old")
        self.write("worker/myce", b"current binary")
        self.write("unrelated/records", b"keep")
        sha = "a" * 64
        self.old = self.write(f"queue/state/myce.db.files/blobs/{sha}", b"bytes")
        self.live = self.root / f"queue/v7/blobs/aa/{sha}"
        self.live.parent.mkdir(parents=True)
        os.link(self.old, self.live)
        db = self.root / "queue/v7/queue.db"
        with sqlite3.connect(db) as conn:
            for table in ("jobs", "attempts", "settings", "extensions", "machines", "policy", "files"):
                conn.execute(f"CREATE TABLE {table} (id TEXT PRIMARY KEY, data BLOB)")
            conn.execute("INSERT INTO files VALUES (?,?)", (sha, json.dumps({"size_bytes": 5}).encode()))
        self.addCleanup(patch.stopall)
        patch("finalize.check_holders").start()

    def write(self, name, data):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return path

    def test_retire_layout_and_keep_live_hardlink(self):
        roles = ["queue", "worker"]
        self.assertEqual(finalize(self.root, roles)["linked_blobs"], 1)
        self.assertTrue(self.old.exists())
        self.assertEqual(finalize(self.root, roles, apply=True)["retired"], 4)
        self.assertFalse(self.old.exists())
        self.assertEqual(self.live.read_bytes(), b"bytes")
        self.assertEqual((self.root / "worker/myce").read_bytes(), b"current binary")
        self.assertEqual((self.root / "unrelated/records").read_bytes(), b"keep")
        self.assertEqual(finalize(self.root, roles, apply=True)["retired"], 0)

    def test_refuse_links_and_missing_live_blob_before_removal(self):
        link = self.root / "queue/v7/old-data"
        link.symlink_to(self.old)
        with self.assertRaisesRegex(ValueError, "symlink points into retired state"):
            finalize(self.root, ["queue", "worker"], apply=True)
        link.unlink()
        self.live.unlink()
        with self.assertRaises(FileNotFoundError):
            finalize(self.root, ["queue", "worker"], apply=True)
        self.assertTrue(self.old.exists())
        self.assertTrue((self.root / "worker/state/job-files/result").exists())


if __name__ == "__main__":
    unittest.main()
