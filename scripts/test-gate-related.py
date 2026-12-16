#!/usr/bin/env python3
"""The quick gate keeps its v7 smoke tests and picks up changed consumers."""

import importlib.util
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("selector", Path(__file__).with_name("gate-related.py"))
selector = importlib.util.module_from_spec(spec)
spec.loader.exec_module(selector)


class SelectorTests(unittest.TestCase):
    def selection(self, changed=(), untracked=()):
        packages = ["mycelium/skills", "mycelium/v7/api", "mycelium/v7/cli",
                    "mycelium/v7/contract", "mycelium/v7/core", "mycelium/v7/plan",
                    "mycelium/v7/scenario"]
        with patch.object(selector, "output", side_effect=[["base"], changed, untracked, packages]):
            return dict(selector.select("origin/main"))

    def test_canaries_run_without_go_changes(self):
        selected = self.selection(["README.md", "internal/retired/source.go"])
        self.assertEqual(set(selected), {"skills", "v7/plan", "v7/scenario"})
        self.assertIn("TestRestart", selected["v7/scenario"])

    def test_changed_and_new_go_tests_run_by_package(self):
        selected = self.selection(["v7/core/queue.go"], ["v7/api/handler_test.go"])
        self.assertEqual(selected["v7/core"], ".")
        self.assertEqual(selected["v7/api"], ".")

    def test_skill_and_schema_consumers_are_included(self):
        for change in ("skills/mycelium/SKILL.md", "clients/python/src/mycelium/client.py"):
            with self.subTest(change=change):
                self.assertIn("@python-client", self.selection([change]))
        self.assertIn("v7/cli", self.selection(["skills/mycelium/SKILL.md"]))
        self.assertIn("v7/contract", self.selection(["docs/schemas/examples/job-running.json"]))

    def test_module_changes_cover_all_packages(self):
        selected = self.selection(["go.mod"])
        self.assertEqual(len(selected), 7)
        self.assertTrue(all(pattern == "." for pattern in selected.values()))


class PullRequestSelectorTests(unittest.TestCase):
    def selection(self, paths):
        packages = [
            "mycelium/v7/core|mycelium/v7/store||",
            "mycelium/v7/store|||",
            "mycelium/v7/worker||mycelium/v7/core|",
            "mycelium/v7/plan|||",
        ]
        with patch.object(selector, "output", side_effect=[paths, packages]):
            return selector.pr_packages("base")

    def test_test_only_changes_do_not_affect_importers(self):
        self.assertEqual(self.selection(["v7/store/store_test.go"]), ["v7/store"])

    def test_source_changes_follow_transitive_and_test_imports(self):
        self.assertEqual(self.selection(["v7/store/store.go"]),
                         ["v7/core", "v7/dev", "v7/scenario", "v7/store", "v7/worker"])

    def test_changes_with_unknown_impact_run_every_suite(self):
        for paths in ([], ["go.mod"], ["v7/removed/example.go"], ["docs/schemas/example.json"]):
            with self.subTest(paths=paths):
                self.assertIsNone(self.selection(paths))


class ReleaseSelectorTests(unittest.TestCase):
    def setUp(self):
        # The release selector also checks disk for tests excluded by go list.
        tree = tempfile.TemporaryDirectory()
        self.addCleanup(tree.cleanup)
        self.addCleanup(os.chdir, Path.cwd())
        os.chdir(tree.name)
        for package in ("v7/contract/pinned", "v7/localfs", "v7/winaccount"):
            Path(package).mkdir(parents=True)
        for path in (Path("v7/cmd/platform_windows_test.go"), Path("v7/wsl/server_linux_test.go")):
            path.parent.mkdir(parents=True)
            path.touch()

    def test_release_includes_embedded_inputs_and_drops_removed_packages(self):
        paths = ["skills/mycelium/SKILL.md", "v7/removed/old.go", "v7/api/routes.go"]
        packages = ["mycelium/" + name + " fixture_test.go" for name in ("skills", "v7/cli", "v7/api", "v7/plan")]
        with patch.object(selector.subprocess, "run") as git, patch.object(selector, "output", side_effect=[packages, packages, paths]):
            git.return_value.returncode = 0
            selected = selector.release_packages("v7.0.1-g123456789")
            self.assertEqual(selected["darwin"], ["./skills", "./v7/api", "./v7/cli"])
            self.assertEqual(selected["linux"], {})

    def test_release_routes_linux_tests_and_lists_truly_testless_packages(self):
        common = ["mycelium/v7/localfs", "mycelium/v7/winaccount", "mycelium/v7/contract/pinned", "mycelium/v7/cmd"]
        darwin = common + ["mycelium/v7/wsl", "mycelium/v7/runtime runtime_test.go"]
        linux = common + ["mycelium/v7/wsl server_linux_test.go", "mycelium/v7/runtime runtime_test.go env_linux_test.go"]
        for version in ("unknown", "v7.0.1-g123456789"):
            outputs = [darwin, linux]
            if version != "unknown":
                outputs.append(["go.mod"])
            outputs.append(["mycelium/v7/cmd platform_windows_test.go"])
            with patch.object(selector.subprocess, "run") as git, patch.object(selector, "output", side_effect=outputs) as calls:
                git.return_value.returncode = 0
                selected = selector.release_packages(version)
                self.assertEqual([c.kwargs["env"]["GOOS"] for c in calls.call_args_list[:2]], ["darwin", "linux"])
                self.assertEqual(selected["darwin"], ["./v7/runtime"])
                self.assertEqual(selected["linux"], {"./v7/runtime": ["env_linux_test.go"],
                                                     "./v7/wsl": ["server_linux_test.go"]})
                self.assertEqual(selected["windows"], ["./v7/cmd"])
                self.assertEqual(selected["no_tests"], ["./v7/contract/pinned", "./v7/localfs", "./v7/winaccount"])

    def test_release_refuses_unrunnable_test_files(self):
        with patch.object(selector, "test_files", return_value={"v7/wsl": set()}):
            with self.assertRaisesRegex(ValueError, "v7/wsl has tests"):
                selector.release_packages("unknown")


if __name__ == "__main__":
    unittest.main()
