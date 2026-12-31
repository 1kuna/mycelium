# Start here

This page takes you from one laptop to two of your own machines, then through a
first real job: submit it, follow it and get its output.

<a id="five-minute-start"></a>

## 1. Try it on one laptop

Follow the [README quick start](../README.md#quick-start) to build `myce` and
run a real CPU command and a command on fake GPU inventory. Continue from
that checkout.

Try your own command with `./myce dev -- ./myce run --portable=false -- echo hello`.
`--portable=false` runs it alone, without sending this checkout. The
temporary cluster needs no installed configuration.

For a fresh project with an input file, its own command and an output folder,
follow the [six-step project journey](../skills/mycelium/setup-project.md#try-a-fresh-project-on-a-laptop).

## 2. Run it on two machines

Follow [Install it](../README.md#install-it) and
[Add a computer](../README.md#add-a-computer) using two Linux or Apple Silicon
Mac computers on the same network. If the hub has a firewall, open TCP port
7332.

From either machine, use the installed command to check that both joined:

```sh
"$HOME/.local/bin/myce" status
```

Check that both machines are listed. On a personal machine, switch lending
to On to take work even while you use it.

## 3. Run a first real job

Use your configured `myce`, or start a temporary cluster with
`myce dev -- sh`.

### Run one command

```sh
myce run --wait -- sh -c 'echo "hello from $(uname -sm)"'
```

With `--wait`, the CLI streams logs and returns the command's exit code.
See [Jobs](jobs.md#one-line-commands) for running outside Git and following
multiple jobs.

### Fetch a verified file

```sh
myce run --out accepted --output result.txt -- sh -c "printf 'mycelium-ease-audit-ok\n' > result.txt"
cat accepted/result.txt
```

`--out` waits, downloads each declared output and verifies its size and SHA-256.

## 4. Make work reusable

### Create and run a reusable entry

Use a disposable Git project with no environment lock. Run `git init` in a new
directory if needed and configure a Git commit identity.

```sh
myce init --entry hello --output result.txt -- sh -c "printf 'mycelium-ease-audit-ok\n' > result.txt"
```

This writes `.mycelium/adapter.yaml` with the following entry. The `project`
field takes its name from your directory.

```yaml
project: example
entries:
  hello:
    run: {command: [sh, -c, printf 'mycelium-ease-audit-ok\n' > result.txt]}
    outputs: {result.txt: results}
```

The entry sends the files on disk. Ignore the fetched files and local receipts
before running it.

```sh
printf 'accepted/\n.mycelium/receipts/\n' >> .gitignore
git add .gitignore .mycelium/adapter.yaml && git commit -qm "Run hello on Mycelium"
myce run --out accepted
```

### Run the same entry from Python

With the [Python client](../clients/python/README.md)
installed, run this from the same project with an OpenSSL build of Python.
It reuses the job when the frozen inputs and key match.

```python
from pathlib import Path
from mycelium import Client

client = Client.from_installed()
client.run_entry("hello", out="accepted")
assert Path("accepted/result.txt").read_bytes() == b"mycelium-ease-audit-ok\n"
```
For longer work, see [checkpoints](files.md#resumable-jobs) and
[repeatable submissions](jobs.md#keyed-submission-and-cancellation).

## Where to go next

| Task | Reference |
| --- | --- |
| Using Mycelium from a coding agent | [Agent skill](../skills/mycelium/SKILL.md) |
| Commands, job YAML, waiting, cancelling, fan-out and dependencies | [Jobs](jobs.md) |
| One reusable instruction file per project | [Adapter](adapter.md) |
| Software environments prepared on each machine | [Environments](environments.md) |
| Input and output files, [checkpoints](files.md#resumable-jobs) and how long they stay | [Files](files.md) |
| Reuse compiled Go packages across jobs | [Warm Go build cache](environments.md#warm-go-build-cache) |
| Model servers and helper processes | [Services](services.md) |
| Priority, fairness and placement | [Scheduling](scheduling.md) |
| Install as services, add machines, upgrade, recover | [Operations](operations.md) |
| Get a message when a machine goes down | [Machine alerts](machine-alerts.md) |
| What status fields mean | [Status](status.md) |
| What a job can and can't reach on a machine | [Native isolation](native-isolation.md) |
| Building and testing Mycelium itself | [Development](development.md) |
| How each machine is measured before it gets work | [Host observations](host-probes.md) |
| What the maintainer has decided | [Decisions](DECISIONS.md) |
| What Mycelium is meant to be | [Product design](design-proposal.md) |
| Architecture and contracts | [v7 spec](v7/spec.md) |
| How custody, memory, scheduling and pipelines work inside | [Custody](v7/custody-model.md), [memory](v7/memory-model.md), [scheduling](v7/scheduling-model.md), [pipelines](v7/pipelines.md) |
| Designs for work still being built | [Queue failover](design-queue-failover.md), [storage layout](design-fleet-storage.md) |

For Python, install `./clients/python` into your project's Python 3.10+
environment. The optional `[yaml]` extra adds YAML job files; submitting a
plain dict doesn't need it. See the
[package API](../clients/python/README.md).
