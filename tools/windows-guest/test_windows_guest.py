import importlib
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

launcher = importlib.import_module("windows-guest")


class DriverExitTest(unittest.TestCase):
    def watch(self, *, vm_exit=None, final_overlay=0):
        driver = Mock(poll=Mock(side_effect=[None, 0]), returncode=0)
        vm = Mock(poll=Mock(side_effect=[None, vm_exit]), returncode=vm_exit)
        worker = Mock(poll=Mock(return_value=[]))
        ready = Mock(spec=Path)
        ready.exists.return_value = True
        sizes = [SimpleNamespace(st_blocks=size // 512) for size in (0, final_overlay)]

        # The first sample is healthy. The fault becomes visible on the
        # same wakeup that reports the driver's successful exit.
        with patch.object(launcher.os, "fstat", side_effect=sizes):
            return launcher.watch_driver(driver, vm, 3, ready, time.monotonic(), worker)

    def test_vm_dies_as_driver_exits_successfully(self):
        with self.assertRaisesRegex(RuntimeError, r"Windows exited during the test \(1\)"):
            self.watch(vm_exit=1)

    def test_overlay_reaches_threshold_as_driver_exits_successfully(self):
        with self.assertRaisesRegex(RuntimeError, "Windows overlay reached its 12 GiB"):
            self.watch(final_overlay=launcher.OVERLAY_BUDGET)

    def test_healthy_driver_exit_succeeds(self):
        self.assertEqual(self.watch(), 0)
