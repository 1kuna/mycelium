#!/usr/bin/env python3
"""Exercise the listener with a stub, and with myce dev when --dev CLI is given."""

import os
from pathlib import Path
import platform
import signal
import subprocess
import sys
import tempfile
import time
import unittest

SCRIPT = Path(__file__).resolve().with_name("myce-ci.sh")
DEV = None


class ListenerTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.scratch = self.root / "runner-temp"
        self.scratch.mkdir()
        self.summary = self.root / "summary"
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.env = {
            "HOME": str(self.root),
            "PATH": f"{self.bin}:{os.environ['PATH']}",
            "GIT_CONFIG_NOSYSTEM": "1",
            "RUNNER_TEMP": str(self.scratch),
            "GITHUB_STEP_SUMMARY": str(self.summary),
            "MYCE_TOKEN": "ambient-fixture-token",
        }
        self.git("init", "-q")
        self.git("config", "user.name", "Fixture")
        self.git("config", "user.email", "fixture@example.invalid")
        (self.repo / "payload").write_text("parent\n")
        self.git("add", "payload")
        self.git("commit", "-qm", "parent")
        self.parent = self.git("rev-parse", "HEAD").strip()
        (self.repo / "payload").write_text("event\n")
        (self.repo / "test.sh").write_text(
            'set -eu\n'
            'test -z "${MYCE_TOKEN+x}"\n'
            'test "$(cat payload)" = event\n'
            'case $1 in\n'
            '  source) test ! -e .git; cat payload > proof.txt ;;\n'
            '  history) git rev-parse HEAD HEAD^ > proof.txt; '
            'git bundle create rerun.bundle HEAD; git show HEAD^:payload >> proof.txt ;;\n'
            'esac\n'
        )
        target_os = platform.system().lower()
        arch = {"aarch64": "arm64", "x86_64": "amd64"}.get(platform.machine(), platform.machine())
        adapter = self.repo / ".mycelium/adapter.yaml"
        adapter.parent.mkdir()
        adapter.write_text(f"""project: sample
entries:
  source:
    class: ci
    source: {{git: HEAD}}
    needs: {{platform: cpu, cpu_cores: 1, memory_gb: 0.125}}
    targets: [{{os: {target_os}, arch: {arch}, platform: cpu}}]
    outputs: {{proof.txt: results}}
    run: {{command: [sh, test.sh, source]}}
  history:
    class: ci
    source: {{git: HEAD}}
    needs: {{platform: cpu, cpu_cores: 1, memory_gb: 0.125, tools: [git]}}
    targets: [{{os: {target_os}, arch: {arch}, platform: cpu}}]
    outputs: {{proof.txt: results}}
    run: {{command: [bash, .myce-ci.sh, restore, sh, test.sh, history]}}
""")
        self.git("add", ".")
        self.git("commit", "-qm", "event")
        self.sha = self.git("rev-parse", "HEAD").strip()
        self.shallow = self.root / "shallow"
        self.git("clone", "-q", "--depth=1", self.repo.as_uri(), str(self.shallow))

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.repo, env=self.env, text=True)

    def command(self, mode, *entries, sha=None, dev=False):
        prefix = [DEV, "dev", "--", str(SCRIPT), "--dev"] if dev else [str(SCRIPT)]
        return [*prefix, "run", mode, sha or self.sha, "sample", "50:1", *entries]

    def call(self, cmd, repo=None):
        return subprocess.run(cmd, cwd=repo or self.repo, env=self.env, text=True,
                              capture_output=True, timeout=90)

    def install_stub(self):
        stub = self.bin / "myce"
        stub.write_text("""#!/bin/bash
set -eu
test -z "${MYCE_TOKEN+x}"
test -z "${GITHUB_STEP_SUMMARY+x}"
case $* in
  "cancel --wait --project sample --key main-ci:"*) echo "$*" >> "$TMPDIR/cancel"; exit ;;
esac
test "$1" = run && test "$2" = --entry && test "$4" = --key && test "$6" = --out
entry=$3 key=$5
echo "$entry $key" >> "$TMPDIR/calls"
[[ $entry != refused ]] || exit 78
printf 'job-%s submitted: project sample, key %s\n' "$entry" "$key" >&2
echo private-payload-log
case $entry in
  failure) exit 2 ;;
  interrupted)
    trap 'touch "$TMPDIR/interrupted"; exit 126' TERM
    touch "$TMPDIR/ready"
    while :; do sleep 0.05; done ;;
esac
""")
        stub.chmod(0o700)

    def test_preflights_and_exact_results(self):
        self.install_stub()
        for sha, repo, mode, message in (
            (self.parent, self.repo, "source-only", "exact event SHA"),
            (self.sha, self.shallow, "full-history", "fetch-depth: 0"),
        ):
            result = self.call(self.command(mode, "source", sha=sha), repo)
            self.assertEqual(result.returncode, 64, result)
            self.assertIn(message, result.stderr)
            self.assertFalse((self.scratch / "calls").exists())
        result = self.call(self.command("source-only", "source", "failure", "refused"), self.shallow)
        self.assertEqual(result.returncode, 1, result)
        self.assertIn(f"{self.sha} source: succeeded; job job-source", result.stdout)
        self.assertIn(f"{self.sha} failure: failed (exit 2); job job-failure", result.stdout)
        self.assertIn(f"{self.sha} refused: submission refused (exit 78); job none", result.stdout)
        self.assertNotIn("private-payload-log", result.stdout + result.stderr)
        self.assertEqual(self.summary.read_text(), result.stdout)
        self.assertCountEqual((self.scratch / "calls").read_text().splitlines(),
                              [f"{entry} main-ci:{self.sha}:{entry}:50:1"
                               for entry in ("source", "failure", "refused")])

    def test_stop_and_cancel_exact_key(self):
        self.install_stub()
        for stop in (signal.SIGINT, signal.SIGTERM):
            with self.subTest(stop=stop), subprocess.Popen(
                self.command("source-only", "interrupted"), cwd=self.repo,
                env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, start_new_session=True,
            ) as child:
                try:
                    for _ in range(150):
                        if (self.scratch / "ready").exists():
                            break
                        time.sleep(0.02)
                    else:
                        self.fail("listener did not start myce")
                    child.send_signal(stop)
                    stdout, stderr = child.communicate(timeout=5)
                finally:
                    if child.poll() is None:
                        os.killpg(child.pid, signal.SIGKILL)
                self.assertEqual(child.returncode, 1, stderr)
                self.assertIn(f"{self.sha} interrupted: detached; job job-interrupted", stdout)
                (self.scratch / "ready").unlink()
                (self.scratch / "interrupted").unlink()
        result = self.call([str(SCRIPT), "cancel", self.sha, "sample", "50:1", "interrupted"])
        self.assertEqual(result.returncode, 0, result)
        self.assertEqual((self.scratch / "cancel").read_text().strip(),
                         f"cancel --wait --project sample --key main-ci:{self.sha}:interrupted:50:1")

    def test_real_dev(self):
        if DEV is None:
            self.skipTest("pass --dev CLI for the real local queue/worker proof")
        (self.bin / "myce").symlink_to(DEV)
        for mode, entry, repo, expected in (
            ("source-only", "source", self.shallow, "event\n"),
            ("full-history", "history", self.repo, f"{self.sha}\n{self.parent}\nparent\n"),
        ):
            with self.subTest(mode=mode):
                before = set(self.scratch.glob("myce-ci.*"))
                result = self.call(self.command(mode, entry, dev=True), repo)
                created = set(self.scratch.glob("myce-ci.*")) - before
                if result.returncode:
                    evidence = [file.read_text() for folder in created for file in folder.glob("*.stderr")]
                    self.fail(f"{result}\n{evidence}")
                self.assertRegex(result.stdout,
                                 rf"{self.sha} {entry}: succeeded; job [a-zA-Z0-9_-]+\n")
                self.assertNotIn("ambient-fixture-token", result.stdout + result.stderr)
                work = created.pop()
                self.assertFalse(created)
                self.assertEqual((work / "0-results/proof.txt").read_text(), expected)
                self.assertFalse((work / "source.bundle").exists())


if __name__ == "__main__":
    if sys.argv[1:2] == ["--dev"]:
        DEV = str(Path(sys.argv.pop(2)).resolve())
        sys.argv.pop(1)
    unittest.main()
