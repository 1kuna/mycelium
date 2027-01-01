---
name: mycelium
description: "Use before running a test suite, build, render, training run, batch of trials or anything else heavy on the computer you're on. `myce run -- COMMAND` runs it on a shared computer with your uncommitted files, then brings back the output, exit code and changed files. No commit needed. Also for GPU work, shared local models, jobs already in Mycelium, and `.mycelium/adapter.yaml` entries."
---

# Mycelium

Put `myce run --` in front of the project's own command, in the folder you'd run it from:

`myce run -- ./scripts/test.sh`

Mycelium works out what the command needs and picks the computer, so leave that choice to it. It sends uncommitted files and returns output and changed files. Let it finish in the background. Put options before `--`.

- **Saved job:** if `.mycelium/adapter.yaml` names one, use `myce run --summary --entry NAME`.
- **PR tests:** When running an attached test on an already-pushed PR commit, use `--github-status SUITE` with a stable public suite name unless the saved entry declares `github_status`.
- **One run per value:** `myce run -- python3 try.py --seed {} ::: 1 2 3`
- **GPU work:** add `--gpu`. If the setup doesn't identify a backend, name it with `--gpu cuda`, `xpu` or `metal`.
- **Keep here:** a check of a few seconds, such as one small test file, or work that needs this computer's hardware, a signed-in app, a running database or Git history. Send whole test suites, even for a quick check.
- **Running the same command on the same files** returns the saved result while it's kept. Add `--key NEW` for a fresh run.
- **If it's refused or stops,** follow the message. If it's only waiting, leave it.
- **Already have a job ID?** Run `myce wait ID` once in the background.

Use `myce run --help` for common options and `myce run --help-all` for the full list.

More: [files, tools and results](references/submit.md) · [failed, slow or stopped](references/waiting.md) · [GPU](references/gpu.md) · [shared local models](references/models.md) · [private data and saves](references/execution.md) · [set up a project](setup-project.md). If something was confusing, tell us with `myce feedback` (`--help` shows how).
