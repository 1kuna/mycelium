import base64
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mycelium import APIError, Client, EntryPreparationError


class AuthoringOriginTests(unittest.TestCase):
    def test_malformed_needs_reports_value_error(self):
        client = Client(token="fixture")
        with self.assertRaisesRegex(ValueError, "needs must be a mapping"):
            client.submit({"name": "example", "project": "example", "needs": "cuda"})

    def test_null_needs_reaches_the_queue(self):
        client = Client(token="fixture")
        with patch.object(client, "_call", return_value={"id": "job"}) as call:
            client.submit({"name": "example", "project": "example", "needs": None})
        self.assertIsNone(call.call_args.args[2]["needs"])

    def test_yaml_and_extension_readers_label_submissions(self):
        try:
            import yaml  # noqa: F401
        except ImportError:
            self.skipTest("install yaml extra")  # Like the other YAML tests; the gate interpreter is offline.
        client = Client(token="fixture")
        with patch.object(client, "_call", return_value={"id": "job"}) as call:
            client.submit("name: example\nproject: example\n", notify="orch")
        self.assertEqual(call.call_args.args[2]["authoring_origin"], "job_spec")
        self.assertEqual(call.call_args.args[1], "/api/jobs/notify")
        self.assertEqual(call.call_args.kwargs["headers"], {"X-Myce-Completion-Target": "orch"})

        with tempfile.TemporaryDirectory() as folder, patch.object(client, "_call", return_value={"id": "job"}) as call:
            path = Path(folder) / "project" / "job.yaml"
            path.parent.mkdir()
            locked = "environment: {lock_file: env/uv.lock, python: '3.12'}"
            path.write_text(locked)
            env = path.parent / "env"
            env.mkdir()
            (env / "uv.lock").write_bytes(b"version = 1\n")
            with self.assertRaisesRegex(FileNotFoundError, "pyproject.toml"):
                client.submit(path)
            (env / "pyproject.toml").write_bytes(b"[project]\n")
            for invalid in ("../uv.lock", "env/unrelated.txt"):
                path.write_text(locked.replace("env/uv.lock", invalid))
                with self.assertRaisesRegex(ValueError, "lock_file"):
                    client.submit(path)
            if os.name != "nt":
                (path.parent / "outside").symlink_to(folder, target_is_directory=True)
                path.write_text(locked.replace("env/uv.lock", "outside/uv.lock"))
                with self.assertRaisesRegex(ValueError, "lock_file"):
                    client.submit(path)
            call.assert_not_called()
            for prefix in ("", "pipeline:\n  stages:\n    - job:\n        "):
                path.write_text(prefix + locked.replace("env/uv.lock", "env/../env/uv.lock"))
                client.submit(path)
                spec = call.call_args.args[2]
                if prefix:
                    spec = spec["pipeline"]["stages"][0]["job"]
                files = spec["environment"]["files"]
                self.assertEqual({n: base64.b64decode(b) for n, b in files.items()},
                                 {"uv.lock": b"version = 1\n", "pyproject.toml": b"[project]\n"})
            client.submit(locked)
            self.assertNotIn("files", call.call_args.args[2]["environment"])

        with tempfile.TemporaryDirectory() as folder:
            with patch.object(client, "submit_and_wait", return_value={
                "id": "job", "state": "succeeded", "output_refs": {}
            }) as submit:
                client.run("example@1", inputs={}, outputs=Path(folder), key="stable", project="example")
        self.assertEqual(submit.call_args.args[0]["authoring_origin"], "extension")
        self.assertEqual(submit.call_args.args[0]["submission_key"], "stable")

    def test_run_entry_passes_notify_to_cli(self):
        prepared = subprocess.CompletedProcess([], 0, stdout='{"job_id":"job"}', stderr="")
        with patch.dict(os.environ, {"MYCE_TOKEN": "fixture", "MYCE_DEV_SESSION_ROOT": ""}), \
                patch("mycelium.client.subprocess.run", return_value=prepared) as run:
            client = Client("http://example.invalid")
            receipt = client.run_entry("example", wait=False, notify="orch", myce="myce")
        self.assertEqual(receipt["job_id"], "job")
        command = run.call_args.args[0]
        self.assertEqual(command[command.index("--notify") + 1], "orch")

    def test_run_entry_rejects_string_arguments_before_submission(self):
        prepared = subprocess.CompletedProcess([], 0, stdout='{"job_id":"job"}', stderr="")
        with patch.dict(os.environ, {"MYCE_TOKEN": "fixture"}, clear=True), \
                patch("mycelium.client.subprocess.run", return_value=prepared) as run:
            client = Client("http://example.invalid")
            for args in ("--count=2", b"--count=2"):
                with self.subTest(args=args), self.assertRaisesRegex(ValueError, "args must be a sequence"):
                    client.run_entry("demo", args=args, wait=False, myce="myce")
            self.assertEqual(run.call_count, 0)

    def test_run_command_uses_argv_and_keeps_resolve_diagnostics(self):
        with patch.dict(os.environ, {"MYCE_TOKEN": "fixture", "MYCE_NOTIFY": "ambient",
                                     "MYCE_DEV_SESSION_ROOT": ""}), patch("mycelium.client.subprocess.run") as run:
            client = Client("http://example.invalid")
            args = ["python3", "my task.py", "--qualify", "$(echo no)"]
            needs = {"platform": ["cuda", "xpu"], "min_device_memory_gb": 16}
            report = {"targets": [{"eligible": False, "reason": "device_memory"}], "discovery": {}}
            run.return_value = subprocess.CompletedProcess([], 1, stdout=json.dumps(report, indent=2),
                                                           stderr="no eligible target\n")
            with self.assertRaises(EntryPreparationError) as refused:
                client.run_command(args, mode="resolve", needs=needs, resumable=True, lock="none", inputs={"example": "a b"},
                                   outputs=["answer"], myce="myce")
            self.assertEqual(refused.exception.receipt, report)
            self.assertEqual(refused.exception.reason, "no eligible target")
            command = run.call_args.args[0]
            flags = command[:command.index("--")]
            self.assertEqual(command[len(flags) + 1:], args)
            self.assertIn("--resolve", flags)
            self.assertIn("--resumable", flags)
            self.assertEqual(flags[flags.index("--lock") + 1], "none")
            self.assertNotIn("--qualify", flags)
            self.assertNotIn("fixture", command)
            self.assertEqual(json.loads(flags[flags.index("--needs") + 1]), needs)
            self.assertIn("example=a b", flags)
            self.assertIn("answer", flags)
            self.assertNotIn("MYCE_NOTIFY", run.call_args.kwargs["env"])
            run.reset_mock()
            for invalid in ([], "sh command", [""]):
                with self.assertRaises(ValueError):
                    client.run_command(invalid, myce="myce")
            with self.assertRaises(ValueError):
                client.run_command(args, mode="repeat", myce="myce")
            with self.assertRaisesRegex(ValueError, "resumable"):
                client.run_command(args, resumable="false", myce="myce")
            with self.assertRaisesRegex(ValueError, "preemptible"):
                client.run_command(args, preemptible="false", myce="myce")
            with self.assertRaisesRegex(ValueError, "preemptible"):
                client.run_entry("example", mode="resolve", preemptible=1, myce="myce")
            with self.assertRaisesRegex(ValueError, "installed authority"):
                Client(token="explicit").run_command(args, myce="myce")
            with self.assertRaisesRegex(ValueError, "out="):
                client.run_command(args, references={"answer": "../reference"}, mode="qualify", myce="myce")
            with patch.dict(os.environ, {"MYCE_TOKEN": "another-session"}), self.assertRaisesRegex(ValueError, "changed"):
                client.run_command(args, myce="myce")
            run.assert_not_called()

            with patch("mycelium.installed.installed_authority",
                       return_value=("https://example.invalid", "installed-secret", None)):
                installed = Client.from_installed("config")
            run.return_value = subprocess.CompletedProcess([], 0, stdout='{"job_id":"job"}', stderr="")
            receipt = installed.run_command(args, mode="verified", references={"answer": "../reference"},
                                            wait=False, myce="myce")
            self.assertEqual(receipt["job_id"], "job")
            command = run.call_args.args[0]
            flags = command[:command.index("--")]
            self.assertIn("--verified", flags)
            self.assertNotIn("--resumable", flags)
            self.assertNotIn("--preemptible", flags)
            self.assertNotIn("--priority", flags)
            self.assertNotIn("--deadline", flags)
            self.assertNotIn("--qualify", flags)
            self.assertIn(str(Path("config").absolute()), flags)
            self.assertNotIn("--queue", flags)  # An explicit queue drops the installed certificate pin.
            self.assertNotIn("MYCE_TOKEN", run.call_args.kwargs["env"])
            self.assertNotIn("installed-secret", command)

    def test_malformed_pipeline_stages_name_the_field(self):
        client = Client(token="fixture")
        with patch.object(client, "_call") as call:
            with self.assertRaisesRegex(ValueError, r"pipeline\.stages must be a list"):
                client.submit({"pipeline": {"stages": 2}})
            call.assert_not_called()

    def test_yaml_path_checks_stage_shape_before_freezing_locks(self):
        try:
            import yaml  # noqa: F401
        except ImportError:
            self.skipTest("install yaml extra")
        client = Client(token="fixture")
        with tempfile.TemporaryDirectory() as folder, patch.object(client, "_call") as call:
            path = Path(folder, "job.yaml")
            path.write_text("pipeline:\n  stages: 2\n")
            with self.assertRaisesRegex(ValueError, r"pipeline\.stages must be a list"):
                client.submit(path)
            call.assert_not_called()

    def test_pipeline_inputs_are_file_references(self):
        client = Client(token="fixture")
        with patch.object(client, "_call", return_value={"id": "job"}) as call:
            local = {"inputs": {"data": "private-source"}}
            for spec in ({**local, "pipeline": {}}, {"pipeline": {"stages": [{"job": local}]}}):
                with self.assertRaisesRegex(ValueError, "inputs") as error:
                    client.submit(spec)
                self.assertNotIn("private-source", str(error.exception))
            for field, value in (("pipeline", {}), ("job_priority", "urgent")):
                with self.assertRaisesRegex(ValueError, field):
                    client.submit({"pipeline": {"stages": [{"job": {field: value}}]}})
            call.assert_not_called()
            tasks = [{"key": "one", "inputs": [{"stage": "infer", "name": "data", "file": {"digest": "uploaded"}}]}]
            client.submit({"job_priority": "low", "pipeline": {"stages": [{"job": {}}], "tasks": tasks}})
            self.assertEqual(call.call_args.args[2]["pipeline"]["tasks"], tasks)

    def test_python_mappings_are_labelled_python(self):
        client = Client(token="fixture")
        with patch.object(client, "_call", return_value={"id": "job"}) as call:
            client.submit({"name": "example", "project": "example"})
            # A label copied from a Job reply's spec is replaced, not kept.
            client.submit({"name": "example", "project": "example", "authoring_origin": "unknown"})
        self.assertEqual([c.args[2]["authoring_origin"] for c in call.call_args_list], ["python", "python"])

        # A queue older than the python label refuses it before creating a job;
        # the same submission is repeated unlabelled and recorded as api there.
        older = APIError(400, '{"code":"job_execution_invalid","error":"authoring_origin must be a supported reader label"}')
        with patch.object(client, "_call", side_effect=[older, {"id": "job"}]) as call:
            self.assertEqual(client.submit({"name": "example", "project": "example"}), {"id": "job"})
        self.assertNotIn("authoring_origin", call.call_args_list[1].args[2])
