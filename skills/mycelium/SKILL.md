---
name: mycelium
description: "Use before running a test suite, build, render, training run, batch of trials or anything else heavy on the computer you're on. `myce run -- COMMAND` runs it on a shared computer with your uncommitted files, then brings back the output, exit code and changed files. No commit needed. Also for GPU work, shared local models, jobs already in Mycelium, and `.mycelium/adapter.yaml` entries."
---

# Mycelium

Run the project's command from its usual folder.

`myce run -- ./scripts/test.sh`

Mycelium sends your files and edits, picks a computer, and returns the outcome and changed files. Let it finish in the background. Options go before `--`.

- **Saved job:** if `.mycelium/adapter.yaml` names one, use `myce run --summary --entry NAME`.
- **One run per value:** `myce run -- python3 try.py --seed {} ::: 1 2 3`
- **GPU:** add `--gpu cuda`, `xpu` or `metal`.
- **Keep here:** quick checks and work that needs this computer's hardware, a signed-in app, a running database or Git history. Send whole test suites.
- **The same command and files** return the saved result. Add `--key NEW` to run it again.
- **Already have a job ID?** Run `myce wait --summary ID` once in the background.

More: [files, tools and options](references/submit.md) · [waiting and errors](references/waiting.md) · [pause or cancel](references/control.md) · [results](references/results.md) · [GPU](references/gpu.md) · [shared local models](references/models.md) · [saves and private data](references/execution.md) · [set up a project](setup-project.md). Tell us what was confusing with [`myce feedback`](references/feedback.md).
