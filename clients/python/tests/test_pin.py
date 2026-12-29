import copy
import json
import unittest
from pathlib import Path
from unittest.mock import patch

from mycelium import Client
from mycelium.client import APIError

REASON = "data_residency: the recordings stay on this machine"
CASES = Path(__file__).with_name("fixtures") / "pin_cases.json"
BASE = {"name": "job", "project": "test", "priority": "experiment", "resumable": True,
        "run": {"command": ["echo", "done"]}, "needs": {"memory_gb": 8, "platform": {"any": True}}}


def merge(base, over):
    for key, value in over.items():
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            merge(base[key], value)
        else:
            base[key] = value
    return base


class PinTests(unittest.TestCase):
    """advanced.pin is sent as the reasoned legacy form, which every queue reads."""

    def sent(self, spec):
        client = Client(token="fixture")
        with patch.object(client, "_call", return_value={"id": "job"}) as call:
            client.submit({"name": "example", "project": "example", **spec})
        body = dict(call.call_args.args[2])
        for field in ("authoring_origin", "name", "project"):
            body.pop(field)
        return body

    def test_pin_lowers_to_the_reasoned_legacy_form(self):
        self.assertEqual(self.sent({"advanced": {"pin": {"host": "b", "reason": REASON}, "resumable": True}}),
                         {"advanced": {"resumable": True, "allowed_machines": ["b"], "requirement_reasons": {"host": REASON}}})
        self.assertEqual(self.sent({"needs": {"gpu": {"count": 1}}, "advanced": {"pin": {"device": "7", "reason": REASON}}}),
                         {"needs": {"gpu": {"count": 1, "devices": ["7"]}}, "advanced": {"requirement_reasons": {"device": REASON}}})

    def test_queue_pin_refusal_surfaces_the_queue_message(self):
        client = Client(token="fixture")
        reason = "reproduce a test failure on this machine"
        message = 'advanced.pin.reason starts with "architecture:" or "data_residency:" and says why'
        error = APIError(400, json.dumps({"code": "job_placement_invalid", "error": message}))
        spec = {**BASE, "advanced": {"pin": {"host": "b", "reason": reason}}}
        with patch.object(client, "_call", side_effect=error) as call:
            with self.assertRaises(APIError) as refused:
                client.submit(spec)
        self.assertEqual(refused.exception.code, "job_placement_invalid")
        self.assertEqual(str(refused.exception), f"Mycelium HTTP 400: {error.body}")
        call.assert_called_once()
        self.assertEqual(call.call_args.args[2]["advanced"],
                         {"allowed_machines": ["b"], "requirement_reasons": {"host": reason}})

    def test_pin_cases(self):
        """The pinned client validation cases retain their published outcomes."""
        raw = CASES.read_text(encoding="utf-8")
        table = json.loads(raw.replace("$R", json.loads(raw)["reason"]))
        client = Client(token="fixture")
        for case in table["cases"]:
            with self.subTest(case["name"]), patch.object(client, "_call", return_value={"id": "job"}) as call:
                spec = merge(copy.deepcopy(BASE), case["spec"])
                if "error" in case:
                    with self.assertRaises(ValueError) as refused:
                        client.submit(spec)
                    self.assertIn(case["error"], str(refused.exception))
                    self.assertTrue(str(refused.exception).startswith("job_placement_invalid: "))
                    call.assert_not_called()
                    continue
                client.submit(spec)
                body = call.call_args.args[2]
                advanced = body.get("advanced", {})
                self.assertNotIn("pin", advanced)
                got = {
                    "allowed_machines": advanced.get("allowed_machines") or body.get("allowed_machines"),
                    "excluded_machines": advanced.get("excluded_machines") or body.get("excluded_machines"),
                    "devices": ((body.get("needs") or {}).get("gpu") or {}).get("devices"),
                    "targets": body.get("targets"),
                    "requirement_reasons": {**body.get("requirement_reasons", {}), **advanced.get("requirement_reasons", {})},
                }
                self.assertEqual({k: v for k, v in got.items() if v}, case["lowered"])


if __name__ == "__main__":
    unittest.main()
