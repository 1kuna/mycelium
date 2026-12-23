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

You need two Linux or Apple Silicon Mac computers on the same trusted home or
office network. This way of joining sends the hub's secret token over plain
HTTP, and anyone who has the token can run commands on your machines.

**On the hub**, the computer that stays on, find its local address (HUB_IP, for
example from `ipconfig getifaddr en0` on a Mac or `hostname -I` on Linux).
Install the queue on that address and a worker beside it, from the checkout in
step 1:

```sh
./myce install queue --listen HUB_IP:7331
./myce install worker
```

If you already installed both for one computer, run `./myce uninstall` first. It
removes only the worker, and the queue keeps its jobs. If the hub has a
firewall, open TCP port 7331.

**On the second machine**, get a `myce` built for it. Either clone and build
there as in step 1, or build on the hub and copy it over, for example
`GOOS=linux GOARCH=amd64 go build -o myce-linux ./v7/cmd` (build a Mac binary
on a Mac). In that folder, fetch the hub's address and token, then install:

```sh
scp HUB_IP:.local/share/mycelium/queue/credentials.json hub.env
set -a; . ./hub.env; set +a
./myce install worker
rm hub.env
```

From either machine, check that both workers joined:

```sh
./myce status
```

Each one is listed as a hypha, the name for a machine that runs jobs. Mycelium
detects laptops by itself and lends them only when idle, plugged in and cool.

A fleet that publishes signed releases can add a machine by pasting one line,
over an encrypted connection. See [`myce invite`](operations.md#4-add-each-other-machine).

## 3. Run a first real job

From either machine:

```sh
./myce run --out accepted --output report.txt -- sh -c 'uname -sm > report.txt'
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
| Input and output files, checkpoints | [Files](files.md) |
| Reuse compiled Go packages across jobs | [Warm Go build cache](../skills/mycelium/references/go-cache.md) |
| Model servers and helper processes | [Services](services.md) |
| Priority, fairness and placement | [Scheduling](scheduling.md) |
| Install as services, add machines, upgrade, recover | [Operations](operations.md) |
| Checkpoint retention | [Resumable jobs](files.md#resumable-jobs) |
| What status fields mean | [Status](status.md) |
| What a job can and can't reach on a machine | [Native isolation](native-isolation.md) |
| Building and testing Mycelium itself | [Development](development.md) |
| Architecture and contracts | [v7 spec](v7/spec.md) |

For Python, install `./clients/python` into your project's Python 3.10+
environment. The optional `[yaml]` extra adds YAML job files; submitting a
plain dict doesn't need it. See the
[package API](../clients/python/README.md).
