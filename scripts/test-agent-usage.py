#!/usr/bin/env python3
"""scripts/agent-usage.py counts use, not mentions, and prints no text."""
import datetime
import importlib.util
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("agent-usage.py")
spec = importlib.util.spec_from_file_location("agent_usage", SCRIPT)
usage = importlib.util.module_from_spec(spec)
sys.dont_write_bytecode = True
spec.loader.exec_module(usage)


class AgentUsageTest(unittest.TestCase):
    def test_counts_use_and_not_searches(self):
        for text, want in (
            ("cd x && myce status abc", ["status"]),
            ("if ! A=1 ~/.local/bin/myce wait a; then", ["wait"]),
            ('x = ["myce logs abc", "ls"]', ["logs"]),
            ('ssh host "~/.local/bin/myce feedback review"', ["feedback"]),
            ('ssh host "myce logs abc"; myce status abc', ["logs", "status"]),
            ('myce status abc && ssh host "myce logs abc"', ["status", "logs"]),
            ('ssh host "myce logs abc"; ssh host "myce status abc"', ["logs", "status"]),
            ('ssh host "cd x && myce status abc"; myce wait abc', ["status", "wait"]),
            ('myce wait abc; ssh host true; rg "myce status" docs', ["wait"]),
            ('ssh host echo myce logs abc; myce status abc', ["status"]),
            ('ssh host sudo -n /usr/local/bin/myce logs abc; myce status abc', ["logs", "status"]),
            ('ssh host sudo -u runner -n myce wait abc', ["wait"]),
            ('ssh host sudo -n echo myce logs abc; myce status abc', ["status"]),
            ('ssh -p 2222 -oUser=fixture -- host myce status abc', ["status"]),
            ('ssh -4p2222 host myce status abc', ["status"]),
            ('ssh -vnJ jump host sudo -n myce logs abc', ["logs"]),
            ('ssh -4p2222 host echo myce logs abc', []),
            ('rg -n "myce status" .', []),
            ("grep 'myce run' docs", []),
        ):
            self.assertEqual(usage.commands(text), want, text)

    def test_ssh_option_can_contain_shell_operators(self):
        text = 'ssh -o "ProxyCommand=nc %h %p || exit 1" host "myce logs abc"'
        self.assertEqual(usage.commands(text), ["logs"])

    def test_says_why_an_agent_asked_again(self):
        job, session = "0123456789abcdef", usage.Follow()

        def call(name, command, reply):
            for part in ({"type": "tool_use", "id": name, "input": {"command": command}},
                         {"type": "tool_result", "tool_use_id": name, "content": reply}):
                session.line(json.dumps({"timestamp": "2026-01-01T00:00:00Z", "message": {"content": [part]}}))

        call("a", "myce run --id-only -- true; myce wait --help", job + "\nExit codes: 0 succeeded")
        call("b", f"myce wait --timeout 9m {job}", "wait timed out; jobs continue")
        call("c", f"myce wait {job}", "Command running in background with ID: b1234567x. Output is in b1234567x.output")
        session.ask("t3", 0, 0, {"taskIds": ["b1234567x"]}, "")
        call("d", "cat b1234567x.output", "")
        call("e", f"sleep 60; myce status {job}", f"{job} running for 1m")
        session.line('{"content": "<task-id>b1234567x</task-id>"}')
        call("f", f"myce logs {job}", "hello")
        self.assertEqual([(r[3], r[4], r[5]) for r in session.rows], [
            ("run", "", 0), ("wait", "", 0), ("wait", "cut", 0), ("look", "watched", 0), ("status", "watched", 60), ("logs", "ended", 0)])

    def test_per_job_rates_are_unknown_until_a_job_is_seen(self):
        calls = [("call", "session", ["status"], 12, 80, 0, False, False, set(), set())]
        counts = usage.summary(calls)
        self.assertEqual((counts["calls"], counts["jobs_seen"], counts["output_tokens"]), (1, 0, 20))
        self.assertIsNone(counts["calls_per_job"])
        self.assertIsNone(counts["output_tokens_per_job"])
        self.assertIsNone(usage.following([])["repeated_checks_per_job"])

    def test_codex_scoped_cells_follow_only_their_own_jobs(self):
        follow = usage.Follow()
        job = "0123456789abcdef"
        other = "abcdef0123456789"
        timestamp = "2026-01-01T00:00:00Z"

        def call(identifier, tool, args, output):
            for payload in (
                {"type": "function_call", "call_id": identifier, "name": tool, "arguments": json.dumps(args)},
                {"type": "function_call_output", "call_id": identifier, "output": output},
            ):
                follow.line(json.dumps({"timestamp": timestamp, "payload": payload}))

        call("run", "exec_command", {"cmd": "myce run -- server"},
             f"Script running with cell ID r1:7\nOutput:\n{job} running")
        call("other", "exec_command", {"cmd": "myce run -- client"},
             f"Script running with cell ID r1:70\nOutput:\n{other} running")
        call("unrelated", "wait", {"cell_id": "r1:700"}, "Script running with cell ID r1:700\nOutput:")
        call("running", "wait", {"cell_id": "r1:7"}, "Script running with cell ID r1:7\nOutput:")
        call("done", "wait", {"cell_id": "r1:7"}, f"Wall time: 0.1 seconds\nOutput:\n{job} succeeded")
        call("closed", "wait", {"cell_id": "r1:7"}, "Unknown cell")
        call("still running", "wait", {"cell_id": "r1:70"}, "Script running with cell ID r1:70\nOutput:")
        self.assertEqual([(r[0], r[4], r[6]) for r in follow.rows if r[3] == "look"], [
            ("running", "watched", (job,)),
            ("done", "watched", (job,)),
            ("still running", "watched", (other,)),
        ])
        self.assertEqual(follow.known, {job: "ended", other: "watched"})

    def test_codex_exec_can_yield_a_nested_shell_session(self):
        follow = usage.Follow()
        job = "0123456789abcdef"
        follow.ask("run", 0, 1, 'text(await tools.exec_command({cmd: "myce run -- sleep 150"}))',
                   "Script running with cell ID r1:7\nOutput:", "exec")
        follow.ask("cell", 1, 1, '{"cell_id":"r1:7"}',
                   f'{{"session_id":45678,"original_token_count":0,"output":"{job} running"}}', "wait")
        follow.ask("unrelated", 2, 1, 'text(await tools.write_stdin({session_id: 456789, chars: ""}))',
                   "", "exec")
        follow.ask("shell", 3, 1, 'text(await tools.write_stdin({session_id: 45678, chars: ""}))',
                   f'{{"exit_code":0,"original_token_count":0,"output":"{job} succeeded"}}', "exec")
        self.assertEqual([(r[0], r[4]) for r in follow.rows],
                         [("run", ""), ("cell", "watched"), ("shell", "watched")])
        self.assertEqual(follow.known[job], "ended")
        counts = usage.following([(False, "session", *row) for row in follow.checks()])
        self.assertEqual(counts["jobs_followed"], 1)
        self.assertEqual(counts["repeated_checks_delivering_outcome"], 1)
        self.assertEqual(counts["sleeps"], 0)

    def test_report_window_distinguishes_dst_fold(self):
        with tempfile.TemporaryDirectory() as directory:
            out = subprocess.run(
                [sys.executable, str(SCRIPT.resolve()), "--root", ".", "--ended", "2027-11-07T01:30:00-05:00",
                 "--days", str(1 / 24)],
                cwd=directory, env=dict(os.environ, TZ="America/New_York"), capture_output=True, text=True, check=True,
            ).stdout
        report = json.loads(out)
        self.assertEqual(report["from"], "2027-11-07T01:30-04:00")
        self.assertEqual(report["to"], "2027-11-07T01:30-05:00")

    def test_report_counts_calls_with_submicrosecond_timestamps(self):
        timestamp = "2026-12-31T19:00:00.123456789-05:00"
        entries = [
            {"type": "function_call", "call_id": "one", "arguments": {"cmd": "myce status"}},
            {"type": "function_call_output", "call_id": "one", "output": "queued"},
        ]
        expected = datetime.datetime(2027, 1, 1, 0, 0, 0, 123456, datetime.timezone.utc).timestamp()
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory, "session.jsonl")
            path.write_text("\n".join(json.dumps({"timestamp": timestamp, "payload": entry}) for entry in entries))
            rows, follow = usage.scan((str(path), expected - 1, expected + 1, True))
        self.assertEqual(usage.summary([row[1:] for row in rows])["calls"], 1)
        self.assertAlmostEqual(follow[0][3], expected, places=6)

    def test_report_holds_counts_only(self):
        job = "0123456789abcdef"
        end = datetime.datetime(2027, 1, 1, tzinfo=datetime.timezone.utc)
        recent_at = end - datetime.timedelta(seconds=1)

        def line(at, content, **message):
            return json.dumps({"timestamp": at.isoformat(), "message": {"content": content, **message}})

        def call(name, at):
            return [line(at, [{"type": "tool_use", "id": name, "input": {"command": f"myce status {job}"}}], usage={"input_tokens": 1000}),
                    line(at, [{"type": "tool_result", "tool_use_id": name, "content": "private words"}])]

        with tempfile.TemporaryDirectory() as directory:
            folder = pathlib.Path(directory, "someproject")
            folder.mkdir()
            recent = call("a", recent_at) + call("old", end - datetime.timedelta(days=30))
            for name, lines in (("one.jsonl", recent), ("fork.jsonl", recent + call("b", recent_at))):
                transcript = folder / name
                transcript.write_text("\n".join(lines))
                os.utime(transcript, (recent_at.timestamp(), recent_at.timestamp()))
            out = subprocess.run(
                [sys.executable, str(SCRIPT.resolve()), "--root", ".", "--ended", end.isoformat()],
                cwd=directory, capture_output=True, text=True, check=True,
            ).stdout
        counts = json.loads(out)["other_projects"]
        self.assertEqual((counts["calls"], counts["jobs_seen"], counts["context_carried_median"]), (2, 1, 1000))
        self.assertEqual(counts["calls_per_job"], 2)
        for private in (job, "private", "someproject"):
            self.assertNotIn(private, out)


if __name__ == "__main__":
    unittest.main()
