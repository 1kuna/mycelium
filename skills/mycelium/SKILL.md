---
name: mycelium
description: "Use before running a test suite, build, render, training run, batch of trials or anything else heavy on the computer you're on. `myce run -- COMMAND` runs it on a shared computer with your uncommitted files, then brings back the output, exit code and changed files. No commit needed. Also for GPU work, shared local models, jobs already in Mycelium, and `.mycelium/adapter.yaml` entries."
---

# Mycelium

Use this project's own command. Put `myce run --` in front of it.
If the project already names a saved suite in `.mycelium/adapter.yaml`,
`myce run --summary --entry NAME` runs it and waits. For just the ID, replace `--summary` with `--id-only`.

Examples for different projects

```sh
myce run -- ./scripts/test.sh
myce run -- uv run pytest
myce run -- python3 try.py --seed {} --out out/{}.json ::: 1 2 3     # one run per value
myce run --gpu cuda -- python3 train.py                             # or xpu, metal. Default: CPU
```

Run it from your usual folder. In Git, Mycelium sends the project with your edits and new, unignored files. It picks a computer, waits, prints output or test totals and brings back edits and new files. Let it finish in the background. One wait gives the result.

Mycelium uses supported lockfiles and can supply common tools like uv, Node, Go and ffmpeg. It can miss tools called deep inside a test. [Tools and dependencies](references/submit.md#run-a-project-command)

**Local work** can be one test file or a check that takes a few seconds. A whole suite is never a quick check. Run it with `myce run`, even when asked to check quickly. Keep work here if it needs this computer's hardware, a signed-in app, a running database or container, or Git history. Jobs get one commit and no `origin/main`. Run a Git-based test selector here, then send the tests it names.

## Good to know

- **Same project command and inputs:** you get the saved result, or rejoin the job if it's still running. A new `--key NAME` forces another run.
- **Ignored files in Git** go if the command names them. For one only the script reads, add `--input PATH`.
- **Outside Git**, named regular files and local Python imports go along. With no local files, you get an empty folder, the worker's tools and a fresh job each time. [Examples](references/quickstart.md)
- **“No project found”** means the job uses a fallback project name. Check the name if the data needs special handling.
- **Settings** go first: `myce run -- PYTHONPATH=src pytest`.
- **Only one system works?** Add `--os macos` or `--os linux`. Leave it out otherwise, because it leaves fewer computers that can start the job.
- **Large results:** name the files you need with `--output PATH`. Edits and paths inferred from arguments or scripts still return. Other new files then share 100 MiB, largest dropped first. Without `--output`, large returns get a warning.
- **[Result files](references/results.md)** normally stay for 72 hours.

## If it doesn't just work

| What you see | What to do |
| --- | --- |
| Command failed | `myce run` passes through its exit code. Other failed or cancelled jobs can return 1 |
| Refused before submission | Check the message. For example, a missing explicit `--lock` exits 64 |
| 125 with a start, wait or download error | Check for a missing program or follow the recovery message. Downloads can fail after success |
| 126 with `Action needed`, detachment or interruption | Waiting or fetching stopped. Address any hold, then follow the message to rejoin |
| Queued, `owner mycelium` | Keep waiting |
| `cant_run_anywhere` | No machine fits. Check the reason. Wait for one to join or [cancel](references/control.md) and change the request |
| `myce wait` exits 5 | Resolve the hold and wait again, or check stalled jobs with `myce logs ID` and continue with `myce wait --verbose ID` |

[Every hold and exit cause](references/waiting.md) · [What gets sent, tools and locks](references/submit.md)

If Mycelium was confusing, slow or wrong, say so with [`myce feedback`](references/feedback.md). That is how it gets fixed.

## Other things you can do

| Task | How |
| --- | --- |
| Several different commands at once | Use `--id-only` in place of `--summary`, `--wait` or `--out DIR`, then `myce wait ID1 ID2 ...` |
| Get the result of a job you have the ID of | `myce wait ID`. It prints the result or cause without repeated log checks |
| See this project's jobs | `myce status` in its folder |
| Run a saved project entry | `myce run --summary --entry NAME`, with `--out DIR` for its files. [Create one](setup-project.md) |
| Require a GPU with at least 16 GiB | `--needs '{platform: [cuda, xpu], min_device_memory_gb: 16}'`. [GPU recipes](references/gpu.md) |
| Urgent work, or work that can wait | `--priority urgent`, or `--priority low --preemptible` if starting over is fine. [Priority](references/waiting.md#set-priority) |
| Save and resume a long run, private data | [Execution](references/execution.md) |
| Production work, or an entry for every kind of computer | [Portability](references/portability.md) |
| Prompt a shared local model | [Models](references/models.md) |
| Put many items through one loaded model | [Pipelines](https://github.com/1kuna/mycelium/blob/main/docs/v7/pipelines.md) |
| Uploads are slowing something down here | `myce quiet 20m`, then `myce quiet off`. Keep submitting |
| Be woken by a webhook instead of waiting | [Wakes](t3-binding.md) |
| Go build reuse and full paths in stack traces | [Go cache](references/go-cache.md) |
| Show someone the computers at work | `myce watch` |
| Set up the command, or run the computers | [Setup](setup-project.md) · [Operations](https://github.com/1kuna/mycelium/blob/main/docs/operations.md) |
