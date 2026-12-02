import unittest
from unittest.mock import patch

from mycelium import Client

REASON = "data_residency: the recordings stay on this machine"


class PinTests(unittest.TestCase):
    """advanced.pin is sent as the reasoned legacy form, which every queue reads."""

    def sent(self, spec):
        client = Client(token="fixture")
        with patch.object(client, "_call", return_value={"id": "job"}) as call:
            client.submit({"name": "example", "project": "example", **spec})
        body = dict(call.call_args.args[2])
        body.pop("authoring_origin")
        body.pop("name")
        body.pop("project")
        return body

    def test_pin_lowers_to_the_reasoned_legacy_form(self):
        self.assertEqual(self.sent({"advanced": {"pin": {"host": "b", "reason": REASON}, "resumable": True}}),
                         {"advanced": {"resumable": True, "allowed_machines": ["b"], "requirement_reasons": {"host": REASON}}})
        self.assertEqual(self.sent({"needs": {"gpu": {"count": 1}}, "advanced": {"pin": {"device": "7", "reason": REASON}}}),
                         {"needs": {"gpu": {"count": 1, "devices": ["7"]}}, "advanced": {"requirement_reasons": {"device": REASON}}})
        self.assertEqual(self.sent({"requirement_reasons": {"min_cpu_cores": REASON},
                                    "advanced": {"pin": {"target": "linux/amd64", "reason": REASON}}}),
                         {"requirement_reasons": {"min_cpu_cores": REASON, "target": REASON},
                          "targets": [{"os": "linux", "arch": "amd64", "platform": ""}]})

    def test_a_pin_the_queue_refuses_is_sent_unchanged(self):
        for pin in ({"host": "b"}, {"host": "b", "reason": "waiting: it was free"},
                    {"host": "b", "device": "0", "reason": REASON}, {"target": "a/b/c/d", "reason": REASON}):
            self.assertEqual(self.sent({"advanced": {"pin": pin}}), {"advanced": {"pin": pin}})
        beside = {"allowed_machines": ["a"], "pin": {"host": "b", "reason": REASON}}
        self.assertEqual(self.sent({"advanced": beside}), {"advanced": beside})


if __name__ == "__main__":
    unittest.main()
