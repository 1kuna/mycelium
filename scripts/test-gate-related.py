#!/usr/bin/env python3
"""Check consumer selection and conservative fallbacks across gate modes."""

import importlib.util
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("selector", Path(__file__).with_name("gate-related.py"))
selector = importlib.util.module_from_spec(spec)
spec.loader.exec_module(selector)


class SelectorTests(unittest.TestCase):
    def selection(self, changed=(), untracked=()):
        packages = ["mycelium/skills", "mycelium/v7/api", "mycelium/v7/cli",
                    "mycelium/v7/contract", "mycelium/v7/core", "mycelium/v7/pour",
                    "mycelium/v7/scenario"]
        with patch.object(selector, "output", side_effect=[["base"], packages]), \
                patch.object(selector, "git_paths", side_effect=[changed, untracked]):
            return dict(selector.select("origin/main"))

    def test_canaries_run_without_go_changes(self):
        selected = self.selection(["README.md", "internal/retired/source.go"])
        self.assertEqual(set(selected), {"skills", "v7/pour", "v7/scenario"})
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

    def test_quick_checks_edited_tools_and_executable_docs(self):
        for path, suite in (("scripts/dev.py", "@dev"),
                            ("skills/mycelium/scripts/go-cache-seed.py", "@go-cache-seed"),
                            ("examples/quickstart.yaml", "@python-client"),
                            ("docs/START-HERE.md", "@python-client"),
                            ("docs/environments.md", "@python-client"),
                            ("docs/environments.md", "@go-cache-seed"),
                            ("docs/v7/pipelines.md", "v7/author")):
            with self.subTest(path=path):
                self.assertIn(suite, self.selection([path]))

    def test_quick_selects_python_for_quoted_git_paths(self):
        with tempfile.TemporaryDirectory() as folder:
            def git(*args):
                return subprocess.check_output(["git", "-C", folder, *args])

            git("init", "-q")
            git("config", "core.quotePath", "true")
            git("config", "core.precomposeUnicode", "true")
            tracked = Path(folder) / "clients/python/tests/café.json"
            tracked.parent.mkdir(parents=True)
            tracked.write_text("{}")
            git("add", ".")
            git("-c", "user.name=Test", "-c", "user.email=test@example.test",
                "commit", "-qm", "Fixture")
            untracked = tracked.with_name("multiline\nfixture.json")
            real_output = selector.output

            def output(*args, **kwargs):
                if args[0] == "go":
                    return []
                return real_output(*args, **kwargs)

            original = Path.cwd()
            with patch.object(selector, "output", side_effect=output):
                try:
                    os.chdir(folder)
                    tracked.write_text('{"changed": true}')
                    with self.subTest("tracked"):
                        self.assertIn("@python-client", dict(selector.select("HEAD")))
                    git("restore", "--", "clients/python")
                    untracked.touch()
                    with self.subTest("untracked"):
                        self.assertIn("@python-client", dict(selector.select("HEAD")))
                finally:
                    os.chdir(original)


class PullRequestSelectorTests(unittest.TestCase):
    def selection(self, *paths):
        packages = [f"mycelium/{name}|||" for name in (
            "docs/schemas", "v7/api", "v7/author", "v7/contract", "v7/env", "v7/files",
            "v7/pour", "v7/scenario", "v7/store",
        )] + [
            "mycelium/skills|||",
            "mycelium/v7/cli|mycelium/skills||",
            "mycelium/v7/cmd|mycelium/v7/cli||",
            "mycelium/v7/core|mycelium/v7/store||",
            "mycelium/v7/worker||mycelium/v7/core|",
            "mycelium/v7/contract/pinned|mycelium/docs/schemas||",
            "mycelium/v7/pour|||",
            "mycelium/v7/dev|mycelium/v7/core mycelium/v7/pour||mycelium/v7/contract/pinned",
        ]
        with patch.object(selector, "output", return_value=packages):
            return selector.pr_suites(paths)

    def test_test_only_changes_do_not_affect_importers(self):
        self.assertEqual(self.selection("v7/store/store_test.go"), ["v7/store"])

    def test_source_changes_follow_transitive_and_test_imports(self):
        self.assertEqual(self.selection("v7/store/store.go"),
                         ["@python-client", "v7/core", "v7/dev", "v7/scenario", "v7/store", "v7/worker"])
        self.assertEqual(self.selection("v7/pour/place.go"),
                         ["@python-client", "v7/dev", "v7/pour", "v7/scenario"])

    def test_prose_and_executable_documents_have_distinct_consumers(self):
        self.assertEqual(self.selection("README.md", "docs/operations.md", "docs/assets/how-it-works.svg"), [])
        self.assertEqual(self.selection("docs/v7/pipelines.md"), ["v7/author"])
        self.assertEqual(self.selection("examples/quickstart-input/hello.txt"), ["@python-client"])

    def test_embedded_skill_reaches_go_consumers_and_executable_guides_reach_python(self):
        self.assertEqual(self.selection("skills/mycelium/SKILL.md"),
                         ["skills", "v7/cli", "v7/cmd", "v7/dev", "v7/scenario"])
        self.assertEqual(self.selection("docs/START-HERE.md"), ["@python-client"])
        self.assertEqual(self.selection("docs/environments.md"), ["@python-client"])
        self.assertEqual(self.selection("v7/cli/cli_test.go"), ["v7/cli"])

    def test_schemas_follow_imports_and_direct_fixture_readers(self):
        self.assertEqual(self.selection("docs/schemas/job-v2.schema.json"), [
            "@python-client", "docs/schemas", "v7/api", "v7/contract", "v7/contract/pinned", "v7/dev", "v7/scenario",
        ])
        self.assertEqual(self.selection("v7/contract/pinned/examples/r6.77_error-job-unknown.json"),
                         ["@python-client", "v7/contract/pinned", "v7/dev", "v7/scenario"])
        self.assertEqual(self.selection("docs/schemas/examples/error-job-unknown.json"),
                         ["v7/api", "v7/contract", "v7/scenario"])

    def test_go_tests_that_read_fixtures_or_run_python_are_selected(self):
        self.assertEqual(self.selection("v7/author/testdata/golden/r677.json"), ["v7/author", "v7/env"])
        self.assertEqual(self.selection("clients/python/src/mycelium/checkpoint.py"),
                         ["@python-client", "v7/files", "v7/scenario"])

    def test_unknown_or_gate_changes_run_every_suite_even_in_a_mixed_diff(self):
        for path in ("go.mod", "v7/removed/example.go", "docs/schemas/example.json",
                     "scripts/gate-related.py", "deploy/myce.service"):
            with self.subTest(path=path):
                self.assertIsNone(self.selection("docs/operations.md", path))

    def test_diff_status_controls_fallback(self):
        for raw, expected in (
                (b"", None),
                (b":100644 100644 a b M\0docs/operations.md\0", ["docs/operations.md"]),
                (b":000000 100644 a b A\0docs/path with spaces\nand newline.md\0",
                 ["docs/path with spaces\nand newline.md"]),
                (b":100644 000000 a b D\0docs/operations.md\0", None),
                (b":100644 100755 a b M\0docs/operations.md\0", None),
                (b":000000 120000 a b A\0docs/operations.md\0", None),
        ):
            with self.subTest(raw=raw), patch.object(selector.subprocess, "check_output", return_value=raw) as git:
                self.assertEqual(selector.pr_paths("base"), expected)
                self.assertIn("--no-renames", git.call_args.args[0])


class PullRequestJobTests(unittest.TestCase):
    def jobs(self, paths, suites):
        tested = {"darwin": ["./v7/core", "./v7/env", "./v7/pour", "./v7/scenario", "./v7/worker"],
                  "linux": {"./v7/env": ["view_linux_test.go"], "./v7/worker": ["image_copy_linux_test.go"]}}
        with patch.object(selector, "pr_paths", return_value=paths) as diff, \
                patch.object(selector, "pr_suites", return_value=suites), \
                patch.object(selector, "release_packages", return_value=tested):
            found = selector.pr_jobs("base")
            diff.assert_called_once_with("base")
            return (found["go"], found["python"], [shard["name"] for shard in found["shards"]],
                    found["linux_covered"], found["linux_needed"])

    def test_python_change_runs_its_suite_without_platform_jobs(self):
        self.assertEqual(self.jobs(["clients/python/tests/test_tuning.py", "docs/services.md"], ["@python-client"]),
                         (False, True, [], [], True))
        self.assertEqual(self.jobs(["clients/python/src/mycelium/tuning.py"],
                                   ["@python-client", "v7/pour", "v7/scenario"]),
                         (False, True, ["integration", "packages"], ["./v7/pour", "./v7/scenario"], True))

    def test_go_change_runs_platform_jobs_and_only_affected_shards(self):
        self.assertEqual(self.jobs(["v7/worker/run.go"], ["v7/scenario", "v7/worker"]),
                         (True, False, ["integration", "packages"], ["./v7/scenario", "./v7/worker"], True))
        core = ["core-1", "core-2", "core-3", "core-4"]
        self.assertEqual(self.jobs(["v7/core/plan_test.go"], ["v7/core"]),
                         (True, False, core, ["./v7/core"], True))

    def test_missing_base_fails_selection(self):
        with patch.object(selector.subprocess, "check_output", side_effect=subprocess.CalledProcessError(128, "git")):
            with self.assertRaises(subprocess.CalledProcessError):
                selector.pr_jobs("missing")

    def test_failed_import_graph_runs_everything(self):
        packages = {"darwin": ["./v7/worker"], "linux": {}}
        with patch.object(selector, "pr_paths", return_value=["v7/worker/run.go"]), \
                patch.object(selector, "pr_imports", side_effect=subprocess.CalledProcessError(1, "go")), \
                patch.object(selector, "release_packages", return_value=packages):
            result = selector.pr_jobs("base")
        self.assertTrue(result["python"])
        self.assertEqual(result["linux_covered"], ["./v7/worker"])

    def test_unknown_change_runs_everything(self):
        everything = (True, True,
                      ["core-1", "core-2", "core-3", "core-4", "integration", "environment", "packages"],
                      ["./v7/core", "./v7/env", "./v7/pour", "./v7/scenario", "./v7/worker"], False)
        self.assertEqual(self.jobs(["go.mod"], None), everything)
        self.assertEqual(self.jobs(None, None), everything)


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

    def test_release_routes_linux_tests_and_lists_truly_testless_packages(self):
        common = ["mycelium/v7/localfs", "mycelium/v7/winaccount", "mycelium/v7/contract/pinned", "mycelium/v7/cmd"]
        darwin = common + ["mycelium/v7/wsl", "mycelium/v7/runtime runtime_test.go"]
        linux = common + ["mycelium/v7/wsl server_linux_test.go", "mycelium/v7/runtime runtime_test.go env_linux_test.go"]
        outputs = [darwin, linux, ["mycelium/v7/cmd platform_windows_test.go"]]
        with patch.object(selector, "output", side_effect=outputs) as calls:
            selected = selector.release_packages()
        self.assertEqual([c.kwargs["env"]["GOOS"] for c in calls.call_args_list[:2]], ["darwin", "linux"])
        self.assertEqual(selected["darwin"], ["./v7/runtime"])
        self.assertEqual(selected["linux"], {"./v7/runtime": ["env_linux_test.go"], "./v7/wsl": ["server_linux_test.go"]})
        self.assertEqual(selected["windows"], ["./v7/cmd"])
        self.assertEqual(selected["no_tests"], ["./v7/contract/pinned", "./v7/localfs", "./v7/winaccount"])

    def test_release_refuses_unrunnable_test_files(self):
        with patch.object(selector, "test_files", return_value={"v7/wsl": set()}):
            with self.assertRaisesRegex(ValueError, "v7/wsl has tests"):
                selector.release_packages()

    def test_linux_release_excludes_only_packages_already_run_in_pr_shards(self):
        linux = {"./v7/runtime": ["env_linux_test.go"], "./v7/wsl": ["server_linux_test.go"]}
        with patch.object(selector, "release_packages", return_value={"linux": linux}):
            self.assertEqual(dict(selector.linux_only(set())), linux)
            self.assertEqual(dict(selector.linux_only({"./v7/runtime"})),
                             {"./v7/wsl": ["server_linux_test.go"]})


class RevertCheckTests(unittest.TestCase):
    def test_reports_restored_files_with_quoted_git_paths(self):
        script = Path(__file__).resolve().with_name("gate-revert-check.py")
        with tempfile.TemporaryDirectory() as folder:
            def git(*args):
                return subprocess.check_output(["git", "-C", folder, *args], text=True)

            paths = [Path(folder, name) for name in ("caf\u00e9.md", "release\nnotes.md", "[release].md")]
            git("init", "-q")
            for name, value in (("user.name", "Test"), ("user.email", "test@example.test"),
                                ("core.quotePath", "true"), ("core.precomposeUnicode", "true")):
                git("config", name, value)
            for content in ("first version", "second version", "first version"):
                for path in paths:
                    path.write_text(content)
                git("add", ".")
                git("commit", "-qm", content)
            result = subprocess.run(
                ["python3", str(script), "HEAD^"], cwd=folder, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
            self.assertIn("3 file(s) restored", result.stdout)


if __name__ == "__main__":
    unittest.main()
