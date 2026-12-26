#!/usr/bin/env python3
"""Count what Mycelium costs the agents on this computer. Needs no model.

    scripts/agent-usage.py [--days 7] [--ended DATE] [--append FILE.jsonl]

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
REMOTE = re.compile(r"\bssh\b[^\n]*?['\"\s/]myce\s+(" + "|".join(COMMANDS) + r")\b")
JOB = re.compile(r"\b[0-9a-f]{16}\b")


def commands(text):
    return CALL.findall(text) or REMOTE.findall(text)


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
    try:
        return datetime.datetime.fromisoformat(str(entry.get("timestamp")).replace("Z", "+00:00")).timestamp()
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
    path, begin, end = job
    own, carried = "mycelium" in path.lower(), 0
    rows, waiting = [], {}
    try:
        lines = open(path, errors="replace")
    except OSError:
        return []
    with lines:
        for line in lines:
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
    return [(own, *r) for r in rows]


def summary(rows):
    calls = [r for r in rows if r[2]]
    by, output, asked, jobs = collections.Counter(), collections.Counter(), collections.Counter(), set()
    for _, path, found, _, out, _, _, _, named, seen in calls:
        by[found[0]] += 1
        output[found[0]] += out // 4
        asked.update((path, j) for j in named)
        jobs |= seen
    carried = [r[5] for r in calls if r[5]]
    n = max(len(jobs), 1)
    return {
        "sessions": len({r[1] for r in calls}), "calls": len(calls), "jobs_seen": len(jobs),
        "calls_per_job": round(len(calls) / n, 2), "output_tokens": sum(output.values()),
        "output_tokens_per_job": round(sum(output.values()) / n), "input_tokens": sum(r[3] for r in calls) // 4,
        "context_carried_median": round(statistics.median(carried)) if carried else 0,
        "status_calls": by["status"],
        "jobs_asked_5_times_or_more": sum(c >= 5 for c in asked.values()),
        "skill_loads": sum(r[6] for r in rows), "reference_reads": sum(r[7] for r in rows),
        "calls_by_command": dict(by.most_common()), "output_tokens_by_command": dict(output.most_common()),
    }


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--days", type=float, default=7)
    p.add_argument("--ended", help="end of the period, such as 2026-12-24 (default: now)")
    p.add_argument("--append", help="also add the counts to this file as one JSON line")
    p.add_argument("--root", action="append", help="transcript folder (default: ~/.claude/projects and ~/.codex/sessions)")
    a = p.parse_args()
    end = datetime.datetime.fromisoformat(a.ended).timestamp() if a.ended else time.time()
    begin = end - a.days * 86400
    roots = a.root or [os.path.expanduser("~/.claude/projects"), os.path.expanduser("~/.codex/sessions")]
    files = [f for r in roots for f in glob.glob(r + "/**/*.jsonl", recursive=True) if os.path.getmtime(f) >= begin]
    with ProcessPoolExecutor(min(6, os.cpu_count() or 1)) as pool:
        found = [r for rows in pool.map(scan, ((f, begin, end) for f in files), chunksize=4) for r in rows]
    # A resumed or forked session repeats earlier lines in a new file.
    unique = {r[1]: r for r in found}.values()
    report = {"from": datetime.datetime.fromtimestamp(begin).isoformat(timespec="minutes"),
              "to": datetime.datetime.fromtimestamp(end).isoformat(timespec="minutes"),
              "other_projects": summary([r[1:] for r in unique if not r[0]]),
              "mycelium_itself": summary([r[1:] for r in unique if r[0]])}
    print(json.dumps(report, indent=1))
    if a.append:
        with open(a.append, "a") as f:
            f.write(json.dumps(report) + "\n")


if __name__ == "__main__":
    main()
