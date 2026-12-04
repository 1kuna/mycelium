import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mycelium import APIError, Client


class AuthoringOriginTests(unittest.TestCase):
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

        with tempfile.TemporaryDirectory() as folder:
            with patch.object(client, "submit_and_wait", return_value={
                "id": "job", "state": "succeeded", "output_refs": {}
            }) as submit:
                client.run("example@1", inputs={}, outputs=Path(folder), key="stable", project="example")
        self.assertEqual(submit.call_args.args[0]["authoring_origin"], "extension")
        self.assertEqual(submit.call_args.args[0]["submission_key"], "stable")

    def test_run_entry_passes_notify_to_cli(self):
        with patch.dict(os.environ, {"MYCE_TOKEN": "fixture", "MYCE_DEV_SESSION_ROOT": ""}):
            client = Client("http://example.invalid")
        prepared = subprocess.CompletedProcess([], 0, stdout='{"job_id":"job"}', stderr="")
        with patch("mycelium.client.subprocess.run", return_value=prepared) as run:
            receipt = client.run_entry("example", wait=False, notify="orch", myce="myce")
        self.assertEqual(receipt["job_id"], "job")
        command = run.call_args.args[0]
        self.assertEqual(command[command.index("--notify") + 1], "orch")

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
