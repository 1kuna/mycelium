#!/usr/bin/env python3
"""Count what Mycelium costs the agents on this computer. Needs no model.

    scripts/agent-usage.py [--days 7] [--ended DATE] [--fresh] [--append FILE.jsonl]

Reads Claude Code and Codex transcripts here and prints counts only: no text,
name, path or job ID leaves this process. Tokens are characters divided by
four. A tool call that also ran other commands counts its whole output, so
output figures are upper bounds.
"""
import argparse
import collections
import datetime
import glob
import json
import os
import re
import statistics
import time
from concurrent.futures import ProcessPoolExecutor

COMMANDS = ("attach cancel dev extension feedback file health host init install leave logs notify parity pause policy "
            "portability priority queue result resume run skill spec status submit upgrade version wait watch").split()
# `myce COMMAND` where a shell would run it. A search for the words isn't use.
# Codex writes its commands as strings in a script, so a string can start one.
START = r"(?:^|[\n;&|({`!]|\$\(|[\[(,:=]\s*[\"'`]|\b(?:do|then|else|if|while|until|time|exec|nohup|command)\s|\btimeout\s+(?:-\S+\s+)*\S+\s)"
CALL = re.compile(START + r"\s*(?:[A-Za-z_]\w*=\S*\s+)*(?:[~$/\w.{}-]*/)?myce\s+(" + "|".join(COMMANDS) + r")\b")
# Match the start of the remote command after SSH options and destination.
# A quoted option value may itself contain spaces or shell operators.
SSH_ARG = r"""(?:[^\s;&|'"\\]|'[^'\n]*'|"(?:[^"\\\n]|\\.)*"|\\.)+"""
SSH_OPTION = r"-(?:[46AaCfGgKkMNnqsTtVvXxYy]*[BbcDEeFIiJLlmOoPpQRSWw]\s*" + SSH_ARG + r"|[46AaCfGgKkMNnqsTtVvXxYy]+|-(?=\s))"
SUDO = r"(?:sudo\s+(?:(?:-[ABEHkNnPSis]+|--)\s+|-[gu]\s*" + SSH_ARG + r"\s+)*)?"
REMOTE = re.compile(r"\bssh\b(?:\s+" + SSH_OPTION + r")*\s+" + SSH_ARG
                    + r"""\s+['"]?\s*""" + SUDO
                    + r"(?:[A-Za-z_]\w*=\S*\s+)*(?:[~$/\w.{}-]*/)?myce\s+("
                    + "|".join(COMMANDS) + r")\b")
STAMP = re.compile(r'"timestamp": ?"([^"]+)"')
HELP = re.compile(r"\bmyce [\w -]*(?:--help|-h)\b[^;&\n]*")  # asks about a command, not a job
JOB = re.compile(r"\b[0-9a-f]{16}\b")
SLEEP = re.compile(r"\bsleep\s+(\d+(?:\.\d+)?)([smh]?)")
LOOP = re.compile(r"\b(?:while|until)\b")
ENDED = re.compile(r"\b(?:succeeded|failed|cancelled)\b")
OPEN = re.compile(r"\b(?:queued|running|preparing|starting|stopping|paused)\b")
# How the two harnesses say that a command goes on without its caller.
BEHIND = re.compile(
    r"(?:background|backgrounded)[^\n]*?\bID:? *([\w-]+)"
    r"|session ID:? (\d+)|cell ID:? ([\w-]+(?::[\w-]+)?)"
    r'|"session_id"\s*:\s*(\d+)\s*,\s*"original_token_count"\s*:', re.I,
)
NESTED_POLL = re.compile(r"""\btools\.write_stdin\s*\(\s*\{[^}]*?["']?session_id["']?\s*:\s*(\d+)\b""")
JOB_LINE = re.compile(
    r'(?:^|\n|\\n|")([0-9a-f]{16}) (submitted|queued|running|preparing|starting|'
    r'stopping|paused|succeeded|failed|cancelled)\b',
)
CUT = re.compile(r"timed out after|exceeded|detached; job|wait interrupted|wait timed out")


def commands(text):
    text = HELP.sub("", text)
    matches = {(match.start(1), match[1]) for pattern in (CALL, REMOTE) for match in pattern.finditer(text)}
    return [command for _, command in sorted(matches)]


def text_of(content):
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(x.get("text") or "" if isinstance(x, dict) else str(x) for x in content)
    return "" if content is None else json.dumps(content)


def shell_text(value):
    """The shell text inside a tool call's arguments, whatever their shape."""
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
        except ValueError:
            return value
        return shell_text(decoded) if isinstance(decoded, (dict, list)) else value
    if isinstance(value, dict):
        return "\n".join(shell_text(value[k]) for k in ("command", "cmd", "input", "code", "script") if k in value)
    return "\n".join(map(str, value)) if isinstance(value, list) else ""


def when(entry):
    stamp = str(entry.get("timestamp")).replace("Z", "+00:00")
    # Apple's Python 3.9 accepts only three or six fractional digits.
    stamp = re.sub(r"(\d{2}:\d{2}:\d{2})[.,](\d+)",
                   lambda match: match[1] + "." + match[2][:6].ljust(6, "0"), stamp, count=1)
    try:
        return datetime.datetime.fromisoformat(stamp).timestamp()
    except ValueError:
        return 0


def events(entry):
    """(kind, call ID, payload) for each tool call and reply in one line."""
    p = entry.get("payload")
    if isinstance(p, dict):  # Codex
        if p.get("type") in ("function_call", "custom_tool_call"):
            yield "call", p.get("call_id"), p.get("arguments") or p.get("input") or ""
        elif p.get("type") in ("function_call_output", "custom_tool_call_output"):
            yield "reply", p.get("call_id"), p.get("output")
        return
    content = (entry.get("message") or {}).get("content")
    for b in content if isinstance(content, list) else ():
        if isinstance(b, dict) and b.get("type") == "tool_use":
            yield "call", b.get("id"), b.get("input") or {}
        elif isinstance(b, dict) and b.get("type") == "tool_result":
            yield "reply", b.get("tool_use_id"), b.get("content")


def scan(job):
    path, begin, end, fresh = job
    own, carried = "mycelium" in path.lower(), 0
    rows, waiting = [], {}
    try:
        lines = open(path, errors="replace")
    except OSError:
        return [], []
    follow = Follow()
    with lines:
        for line in lines:
            if fresh and (stamp := STAMP.search(line)):
                if when({"timestamp": stamp[1]}) < begin:
                    return [], []
                fresh = False
            follow.line(line)
            meta = '"session_meta"' in line
            if not meta and not waiting and "myce" not in line and '"usage"' not in line and "last_token_usage" not in line:
                continue
            try:
                entry = json.loads(line)
            except ValueError:
                continue
            if not isinstance(entry, dict):
                continue
            payload = entry.get("payload") if isinstance(entry.get("payload"), dict) else {}
            if meta:  # Codex files are named by date, so the folder says whose work it is
                own = own or "mycelium" in str(payload.get("cwd")).lower()
            usage = (entry.get("message") or {}).get("usage") if isinstance(entry.get("message"), dict) else None
            if usage:
                carried = sum(usage.get(k) or 0 for k in ("input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens"))
            info = payload.get("info")
            if isinstance(info, dict) and info.get("last_token_usage"):
                carried = info["last_token_usage"].get("input_tokens") or carried
            for kind, call, body in events(entry):
                if kind == "call":
                    text, at = shell_text(body), when(entry)
                    found = commands(text)
                    skill = isinstance(body, dict) and body.get("skill") == "mycelium"
                    reference = "skills/mycelium/" in text or isinstance(body, dict) and "skills/mycelium/" in str(body.get("file_path"))
                    if (found or skill or reference) and begin <= at < end:
                        waiting[call] = (found, text, carried, skill, reference)
                elif call in waiting:
                    found, text, context, skill, reference = waiting.pop(call)
                    reply = text_of(body)
                    rows.append((call, path, found, len(text), len(reply), context, skill, reference,
                                 set(JOB.findall(text)) if "status" in found else set(),
                                 set(JOB.findall(text + "\n" + reply)) if found else set()))
    return [(own, *r) for r in rows], [(own, path, *r) for r in follow.checks() if begin <= r[1] < end]


class Follow:
    """How one session follows its jobs: each question about them, and what it already knew.

    A check is a call that asks about jobs: run, submit, status, wait, logs, or a
    look at a command that waits for them in the background. It repeats when the
    session had asked about all of those jobs before. `knew` says what the last
    answer was: "open" (still going), "cut" (its wait ended early), "watched" (a
    command still waits for them), "held" (needs a fix) or "ended".
    """

    def __init__(self):
        self.rows, self.open, self.last, self.known, self.behind, self.active = [], {}, set(), {}, {}, False
        self.identified = {}

    def checks(self):
        for row in self.rows:
            jobs = {self.identified.get(job, job) for job in row[6]}
            yield (*row[:6], tuple(sorted(jobs)), *row[7:])

    def line(self, line):
        self.active = self.active or "myce" in line
        if not self.active:
            return
        if "<task-id>" in line:  # Claude Code says that a background command ended
            for name in re.findall(r"<task-id>([\w-]+)</task-id>", line):
                for job in self.behind.pop(name, ()):
                    self.known[job] = "ended"
        if '"tool_' not in line and "_call" not in line:
            return
        try:
            entry = json.loads(line)
        except ValueError:
            return
        for kind, call, body in events(entry) if isinstance(entry, dict) else ():
            if kind == "call":
                payload = entry.get("payload") or {}
                tool = payload.get("name") if isinstance(payload, dict) else None
                self.open[call] = (when(entry), body, tool)
            elif call in self.open:
                at, body_in, tool = self.open.pop(call)
                self.ask(call, at, max(0, when(entry) - at), body_in, text_of(body), tool)

    def ask(self, call, at, took, body, reply, tool=None):
        text = shell_text(body)
        whole = body if isinstance(body, str) else json.dumps(body)
        verbs = set(commands(text)) & {"status", "wait", "logs", "attach", "run", "submit"}
        # The command after `myce run --` is the worker's work, not a local wait.
        local = re.split(r"\bmyce\s+run\b[^\n]*?\s--\s", text, maxsplit=1)[0] if "run" in verbs else text
        slept = [float(n) * {"m": 60, "h": 3600}.get(unit, 1) for n, unit in SLEEP.findall(local)]
        pending = {j for j, knew in self.known.items() if knew != "ended"}
        marks = isinstance(body, dict) and "taskIds" in body  # tells T3 to wait, and shows nothing
        if tool in {"wait", "write_stdin"}:
            args = body
            if isinstance(args, str):
                try:
                    args = json.loads(args)
                except ValueError:
                    args = {}
            field = "cell_id" if tool == "wait" else "session_id"
            handles = [str(args.get(field))] if isinstance(args, dict) else []
        elif tool == "exec":
            handles = NESTED_POLL.findall(whole)
        else:
            handles = []
        poll = tool in {"wait", "write_stdin"} or bool(handles)
        if poll:
            looked = [handle for handle in handles if handle in self.behind]
        else:
            looked = [] if marks else [name for name in self.behind if re.search(
                r"(?:session|cell)_?id\W{1,6}%s\b" % re.escape(name)
                if len(name) < 8 else re.escape(name), whole, re.I)]
        if not verbs and not looked:
            if slept and max(slept) >= 5 and pending:
                self.rows.append((call, at, took, "sleep", "", 0, (), False, len(reply), False))
            return
        new = bool(verbs & {"run", "submit"})
        observed_jobs = JOB_LINE.findall(reply) if looked and poll else []
        if looked and not verbs:
            verb, jobs = "look", set().union(*(self.behind[n] for n in looked))
            if poll and len(jobs) == 1:
                pending_id = next(iter(jobs))
                actual = {job_id for job_id, _ in observed_jobs}
                if not JOB.fullmatch(pending_id) and len(actual) == 1:
                    job_id = next(iter(actual))
                    self.identified[pending_id] = job_id
                    self.known[job_id] = self.known.pop(pending_id)
                    for watching_jobs in self.behind.values():
                        if pending_id in watching_jobs:
                            watching_jobs.remove(pending_id)
                            watching_jobs.add(job_id)
                    jobs = actual
        else:
            verb = "run" if new else "wait" if verbs & {"wait", "attach"} else "logs" if "logs" in verbs else "status"
            jobs = set(JOB.findall(text)) or set(JOB.findall(reply)) & set(self.known) or (set(JOB.findall(reply)) if new else set(self.last))
        names = [next(filter(None, m)) for m in BEHIND.findall(reply)]
        if poll and not verbs:
            # A completed wait can yield a new handle for a nested command.
            # The old handle is only live if the harness yields it again.
            for handle in looked:
                if handle not in names:
                    self.behind.pop(handle)
        jobs = jobs or set(names)  # a run in the background hasn't said which job it is
        knew = [self.known.get(j, "sent") for j in jobs]
        repeat = bool(jobs) and "sent" not in knew and not new
        order = ("watched", "cut", "open", "held", "ended")
        state = min(filter(None, knew), key=order.index) if repeat else ""
        # One final read delivers the verdict. Keep it visible separately from
        # reads that only checked whether the process was still going.
        finished = {job_id for job_id, status in observed_jobs if ENDED.fullmatch(status)}
        verdict = verb == "look" and bool(jobs) and jobs <= finished
        self.rows.append((call, at, took, verb, state, sum(slept), tuple(sorted(jobs)),
                          bool(slept and LOOP.search(local)), len(reply), verdict))
        self.last = jobs or self.last
        if "--id-only" in text and "wait" not in verbs:
            now = "sent"
        elif names:
            for name in names:
                self.behind[name] = jobs
            now = "watched"
        elif "Action needed" in reply:
            now = "held"
        elif CUT.search(reply):
            now = "cut"
        elif ENDED.search(reply) or verb == "wait":
            now = "ended" if verb in ("run", "wait") or not OPEN.search(reply) or verdict else "open"
        else:
            now = "sent" if new else "open"
        if now == "open" and state == "watched" and any(jobs & watched for watched in self.behind.values()):
            now = "watched"
        for j in jobs:
            self.known[j] = now


def summary(rows):
    calls = [r for r in rows if r[2]]
    by, output, asked, jobs = collections.Counter(), collections.Counter(), collections.Counter(), set()
    for _, path, found, _, out, _, _, _, named, seen in calls:
        by[found[0]] += 1
        output[found[0]] += out // 4
        asked.update((path, j) for j in named)
        jobs |= seen
    carried = [r[5] for r in calls if r[5]]
    n = len(jobs)
    return {
        "sessions": len({r[1] for r in calls}), "calls": len(calls), "jobs_seen": n,
        "calls_per_job": round(len(calls) / n, 2) if n else None, "output_tokens": sum(output.values()),
        "output_tokens_per_job": round(sum(output.values()) / n) if n else None, "input_tokens": sum(r[3] for r in calls) // 4,
        "context_carried_median": round(statistics.median(carried)) if carried else 0,
        "status_calls": by["status"],
        "jobs_asked_5_times_or_more": sum(c >= 5 for c in asked.values()),
        "skill_loads": sum(r[6] for r in rows), "reference_reads": sum(r[7] for r in rows),
        "calls_by_command": dict(by.most_common()), "output_tokens_by_command": dict(output.most_common()),
    }


def following(rows):
    checks, jobs = [r for r in rows if r[5] != "sleep"], collections.Counter()
    repeats = [r for r in checks if r[6]]
    for _, path, _, _, _, _, knew, _, named, _, _, _ in checks:
        for j in named:
            jobs[path, j] += bool(knew)
    sleeps = [r for r in rows if r[5] == "sleep" or r[7] >= 5]
    n = len(jobs)
    return {
        "jobs_followed": n, "repeated_checks": len(repeats), "repeated_checks_per_job": round(len(repeats) / n, 2) if n else None,
        "jobs_never_asked_again": sum(c == 0 for c in jobs.values()), "jobs_asked_again_5_times_or_more": sum(c >= 5 for c in jobs.values()),
        "repeats_by_what_was_known": dict(collections.Counter(r[6] for r in repeats).most_common()),
        "repeats_by_question": dict(collections.Counter(r[5] for r in repeats).most_common()),
        "repeated_checks_delivering_outcome": sum(r[11] for r in repeats),
        "sleeps": len(sleeps), "sleep_hours": round(sum(r[4] for r in sleeps) / 3600, 1), "hand_made_loops": sum(r[9] for r in checks),
    }


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--days", type=float, default=7)
    p.add_argument("--ended", help="end of the period, such as 2026-12-24 (default: now)")
    p.add_argument("--fresh", action="store_true", help="only sessions that began in the period, as older ones keep the skill they loaded")
    p.add_argument("--append", help="also add the counts to this file as one JSON line")
    p.add_argument("--root", action="append", help="transcript folder (default: ~/.claude/projects and ~/.codex/sessions)")
    a = p.parse_args()
    end = datetime.datetime.fromisoformat(a.ended).timestamp() if a.ended else time.time()
    begin = end - a.days * 86400
    roots = a.root or [os.path.expanduser("~/.claude/projects"), os.path.expanduser("~/.codex/sessions")]
    files = [f for r in roots for f in glob.glob(r + "/**/*.jsonl", recursive=True) if os.path.getmtime(f) >= begin]
    files.sort(key=os.path.getsize, reverse=True)  # the longest first, so none is left to run alone
    with ProcessPoolExecutor(min(6, os.cpu_count() or 1)) as pool:
        scans = list(pool.map(scan, ((f, begin, end, a.fresh) for f in files)))
    found = [r for rows, _ in scans for r in rows]
    # A resumed or forked session repeats earlier lines in a new file.
    unique = {r[1]: r for r in found}.values()
    asked = {r[2]: r for _, rows in scans for r in rows}.values()
    report = {"from": datetime.datetime.fromtimestamp(begin, datetime.timezone.utc).astimezone().isoformat(timespec="minutes"),
              "to": datetime.datetime.fromtimestamp(end, datetime.timezone.utc).astimezone().isoformat(timespec="minutes"),
              "other_projects": summary([r[1:] for r in unique if not r[0]]),
              "mycelium_itself": summary([r[1:] for r in unique if r[0]])}
    for name, own in (("other_projects", False), ("mycelium_itself", True)):
        for harness, codex in (("claude", False), ("codex", True)):
            report[name]["following_" + harness] = following([r for r in asked if r[0] == own and (".codex" in r[1]) == codex])
    print(json.dumps(report, indent=1))
    if a.append:
        with open(a.append, "a") as f:
            f.write(json.dumps(report) + "\n")


if __name__ == "__main__":
    main()
