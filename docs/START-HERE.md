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

You need two Linux or Apple Silicon Mac computers on the same home or office
network.

**On the hub**, the computer that stays on, install the queue and a worker
beside it, from the checkout in step 1:

```sh
./myce install queue
./myce install worker
```

If the hub has a firewall, open TCP port 7332.

**Add the second computer.** Run this on the hub, and paste the line it prints
into a terminal on the new computer:

```sh
./myce attach
```

The hub then shows which computer is asking. Answer yes. See
[add a computer](../README.md#add-a-computer) for what the line does and what to
do when the two computers are of different kinds.

From either machine, use the installed command to check that both joined:

```sh
"$HOME/.local/bin/myce" status
```

Each one is listed as a hypha, the name for a machine that runs jobs. Mycelium
detects laptops by itself and lends them only when idle, plugged in and cool.

## 3. Run a first real job

From either machine, in the folder where you want the result:

```sh
"$HOME/.local/bin/myce" run --portable=false --out accepted --output report.txt -- sh -c 'uname -sm > report.txt'
cat accepted/report.txt
```

Use [job commands](jobs.md) to follow a detached job, fetch results or
confirm a cancelled attempt has released its machine.

## 4. Make work reusable

Use [the runnable entry example](../skills/mycelium/references/quickstart.md#create-and-run-a-reusable-entry)
for your first committed adapter. Use a [checkpoint](files.md#resumable-jobs)
for work that should survive departure or preemption. For repeatable
submissions, keep the [job key](jobs.md#keyed-submission-and-cancellation).

## Where to go next

| Task | Reference |
| --- | --- |
| Using Mycelium from a coding agent | [Agent skill](../skills/mycelium/SKILL.md) |
| Commands, job YAML, waiting, cancelling, fan-out and dependencies | [Jobs](jobs.md) |
| One reusable instruction file per project | [Adapter](adapter.md) |
| Software environments prepared on each machine | [Environments](environments.md) |
| Input and output files, [checkpoints](files.md#resumable-jobs) and how long they stay | [Files](files.md) |
| Reuse compiled Go packages across jobs | [Warm Go build cache](../skills/mycelium/references/go-cache.md) |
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
| Designs for work still being built | [Queue failover](design-queue-failover.md), [model serving](design-model-serving.md), [storage layout](design-fleet-storage.md) |

For Python, install `./clients/python` into your project's Python 3.10+
environment. The optional `[yaml]` extra adds YAML job files; submitting a
plain dict doesn't need it. See the
[package API](../clients/python/README.md).
