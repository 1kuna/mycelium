"""Exercise the release gate locally with a fake toolchain and fleet."""
import contextlib
import importlib.util
import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import DEFAULT, Mock, patch

spec = importlib.util.spec_from_file_location("deploy", Path(__file__).with_name("v7-deploy.py"))
deploy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy)


class ReleaseTests(unittest.TestCase):
    def test_failed_checks_stop_before_publication(self):
        for failure in ("vet", "test"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                tool = root / "go"
                tool.write_text("""#!/bin/sh
case "$1" in
    env) echo "$GOCACHE" ;;
    vet|test)
        echo "go $*"
        if [ "$1" = "$FAIL_STEP" ]; then exit 7; fi ;;
    *) exit 2 ;;
esac
""")
                tool.chmod(0o755)
                env = dict(PATH=tmp + os.pathsep + os.environ["PATH"], GOCACHE=str(root / "cache"),
                           FAIL_STEP=failure)
                mac = Mock()
                mac.system.return_value, mac.machine.return_value = "Darwin", "arm64"
                fake = patch.multiple(deploy, platform=mac, build=DEFAULT, sign=DEFAULT, publish=DEFAULT,
                                      clean_commit=Mock(return_value="123456789"),
                                      status=Mock(return_value={"queue_release": "old"}), run=DEFAULT)
                with fake as calls, patch.dict(os.environ, env), contextlib.redirect_stderr(io.StringIO()):
                    calls["run"].return_value = "./v7/plan\n"
                    with self.assertRaisesRegex(ValueError, "release checks failed"):
                        deploy.deploy({"ledger": tmp, "publisher_url": "https://example.test"}, 1)
                    calls["publish"].assert_not_called()
                    self.assertFalse(any("approve" in call.args for call in calls["run"].call_args_list))
                log = next(root.glob("*/tests.log")).read_text()
                self.assertIn("go " + failure, log)
                if failure == "test":
                    self.assertIn("./v7/plan", log)

    def test_convergence_requires_one_complete_snapshot(self):
        def snapshot(*machines):
            return {"queue_release": "new", "hyphas": [{"id": name, "version": "new"} for name in machines]}

        # One worker's ID is also the name of the queue field in the receipt.
        reads = [snapshot("first"), snapshot("queue"), None, snapshot("queue", "first")]
        with patch.object(deploy, "status", side_effect=reads), patch.object(deploy.time, "sleep"):
            receipt = deploy.convergence("cli", [], "new", {"queue", "first"}, 0, float("inf"))
        self.assertTrue(receipt["all_converged"])
        self.assertEqual([m["version"] for m in receipt["machines"]], ["new", "new"])


if __name__ == "__main__":
    unittest.main()
