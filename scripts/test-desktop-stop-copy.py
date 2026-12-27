#!/usr/bin/env python3
import unittest
from pathlib import Path


class DesktopStopCopy(unittest.TestCase):
    def test_stop_now_describes_what_the_local_worker_does(self):
        files = {
            "apps/macos-menubar/Sources/MyceliumMenuUI/Popover.swift":
                "Stops jobs that are still saving.",
            "apps/windows-tray/WorkerWindow.xaml.cs":
                "Stopping jobs on this PC.",
        }
        for path, wording in files.items():
            with self.subTest(path=path):
                source = Path(path).read_text()
                self.assertNotIn("Jobs restart elsewhere from their last save.", source)
                self.assertIn(wording, source)


if __name__ == "__main__":
    unittest.main()
