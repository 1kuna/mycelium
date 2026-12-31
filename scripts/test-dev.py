#!/usr/bin/env python3
"""Exercise the focused command in disposable Git and Go worktrees."""

import os
from pathlib import Path
import shlex
import shutil
import stat
import subprocess
import tempfile
import unittest


SCRIPTS = Path(__file__).resolve().parent


class DevTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="mycelium-dev-test-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name) / "checkout"
        self.env = dict(os.environ, TMPDIR=temporary.name)
        self.put("go.mod", "module example.com/focused\n\ngo 1.25.6\n")
        self.put("one/one.go", "package one\n")
        self.put("two/two.go", "package two\n")
        self.put("one/one_test.go", """package one
import "testing"
func TestExample(t *testing.T) {}
func TestExampleSuffix(t *testing.T) { t.Fatal("wrong test ran") }
func TestSkipped(t *testing.T) { t.Skip("fixture") }
""")
        self.git("init", "-q")
        self.git("add", "--", "go.mod", "one", "two")
        self.git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.com",
                 "commit", "-qm", "base")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        (self.root / "scripts").mkdir()
        for filename in ("dev.sh", "dev.py"):
            shutil.copy2(SCRIPTS / filename, self.root / "scripts")
        self.put(".git/info/exclude", "/scripts/\n")

    def put(self, name, content):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)

    def git(self, *args):
        return subprocess.run(["git", *args], cwd=self.root, check=True, capture_output=True)

    def dev(self, *args, status=0):
        result = subprocess.run(
            [self.root / "scripts/dev.sh", *args], cwd=self.root / "one",
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=self.env,
        )
        self.assertEqual(result.returncode, status, result.stdout)
        return result.stdout

    def test_explain_selects_committed_staged_unstaged_and_untracked(self):
        self.put("one/one.go", "package one\nconst committed = 1\n")
        self.git("add", "one/one.go")
        self.git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.com",
                 "commit", "-qm", "branch edit")
        self.put("two/two.go", "package two\nconst staged = 1\n")
        self.git("add", "two/two.go")
        self.put("two/two.go", "package two\n")  # Also differs from the index.
        self.put("two/testdata/value\nwith space.txt", "fixture")
        self.put("three/three_test.go", "package three\n")
        output = self.dev("--explain")
        self.assertIn("4 changed path(s)", output)
        self.assertIn("&& myce run -- go test -count=1 ./one ./three ./two", output)
        self.assertNotIn("Timing:", output)

    def test_empty_unmapped_and_mixed_selections(self):
        self.assertIn("No Go packages selected", self.dev(status=2))
        self.put("go.mod", "module example.com/focused\n\ngo 1.25.6\n// changed\n")
        self.assertIn("Unmapped paths: 'go.mod'", self.dev("--explain", status=2))
        self.put("one/one.go", "package one\nconst edited = 1\n")
        output = self.dev("--explain", status=2)
        self.assertIn("myce run -- go test -count=1 ./one", output)
        self.assertNotIn("./...", output)

    def test_explain_prints_remote_core_command_without_running_locally(self):
        self.put("v7/core/core.go", "package core\n")
        self.assertIn("myce run -- go test -count=1 ./v7/core", self.dev("--explain"))
        self.assertIn("The full core suite writes large databases", self.dev(status=2))

    def test_default_runs_selected_go_package(self):
        self.put("one/one.go", "package one\nconst edited = 1\n")
        self.put("one/one_test.go", "package one\nimport \"testing\"\nfunc TestExample(t *testing.T) {}\n")
        self.assertIn("Passed 1 top-level Go tests", self.dev())

    def test_exact_names_and_zero_tests(self):
        self.assertIn("Passed 1 top-level Go tests", self.dev("TestExample"))
        self.put("two/new_test.go", "package two\nimport \"testing\"\nfunc TestExample(t *testing.T) {}\n")
        self.assertIn("Specify a package", self.dev("TestExample", status=2))
        (self.root / "two/new_test.go").unlink()
        self.assertIn("Passed 1 top-level Go tests", self.dev("one", "TestExample"))
        output = self.dev("./one", "TestExample", "TestMissing", "TestSkipped", status=1)
        self.assertIn("Requested tests without a pass: 'TestMissing', 'TestSkipped'", output)
        self.assertIn("No passing top-level Go tests", self.dev("./one", "TestMissing", status=1))
        self.assertIn("No passing top-level Go tests", self.dev("./two", status=1))

    def test_failure_has_reproduction_context_timing_and_private_log(self):
        output = self.dev("./one", "TestExampleSuffix", status=1)
        self.assertIn("wrong test ran", output)
        self.assertIn("one/one_test.go:4 >", output)
        self.assertIn("go test wall", output)
        self.assertIn("build to first package", output)
        self.assertIn("startup/wait to first test", output)
        self.assertIn("test sum", output)
        reproduction = output.split("Reproduce: ", 1)[1].splitlines()[0]
        self.assertIn("&& go test -json -count=1 -run '^TestExampleSuffix$' ./one", reproduction)
        log = Path(shlex.split(output.split("Full log: ", 1)[1])[0])
        self.assertEqual(stat.S_IMODE(log.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(log.parent.stat().st_mode), 0o700)
        self.assertIn('"Action":"fail"', log.read_text())

    def test_build_failure_uses_compiler_diagnostic_and_source(self):
        self.put("one/one.go", "package one\nvar issue = missingSymbol\n")
        output = self.dev("./one", "TestExample", status=1)
        self.assertIn("undefined: missingSymbol", output)
        self.assertIn("one/one.go:2 >", output)

    def test_edit_one_test_skips_unrelated_failure(self):
        path = self.root / "one/one_test.go"
        path.write_text(path.read_text().replace("TestExample(t *testing.T) {}", 'TestExample(t *testing.T) { t.Log("edit") }'))
        self.assertIn("focused on edited tests", self.dev("--explain"))
        self.assertIn("Passed 1 top-level Go tests", self.dev())

    def test_setup_edit_keeps_package_coverage(self):
        self.put("one/main_test.go", 'package one\nimport "testing"\nfunc TestMain(m *testing.M) { m.Run() }\n')
        self.git("add", "one/main_test.go")
        self.git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.com", "commit", "-qm", "setup")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.put("one/main_test.go", 'package one\nimport "testing"\nfunc TestMain(m *testing.M) { _ = m.Run() }\n')
        output = self.dev("--explain")
        self.assertIn("myce run -- go test -count=1 ./one", output)


if __name__ == "__main__":
    unittest.main()
