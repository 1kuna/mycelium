#!/usr/bin/env python3
"""The quick gate keeps its v7 smoke tests and picks up changed consumers."""

import importlib.util
from pathlib import Path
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

    def test_release_includes_embedded_inputs_and_drops_removed_packages(self):
        paths = ["skills/mycelium/SKILL.md", "v7/removed/old.go", "v7/api/routes.go"]
        packages = ["mycelium/skills", "mycelium/v7/cli", "mycelium/v7/api", "mycelium/v7/plan"]
        with patch.object(selector.subprocess, "run") as git, patch.object(selector, "output", side_effect=[paths, packages]):
            git.return_value.returncode = 0
            self.assertEqual(selector.release_packages("v7.0.1-g123456789"), ["./skills", "./v7/api", "./v7/cli"])

    def test_missing_release_commit_requires_all_packages(self):
        self.assertEqual(selector.release_packages("unknown"), ["./..."])
        with patch.object(selector.subprocess, "run") as git:
            git.return_value.returncode = 1
            self.assertEqual(selector.release_packages("v7.0.1-g123456789"), ["./..."])


if __name__ == "__main__":
    unittest.main()
