# Start here

This page takes you from one laptop to two of your own machines, then through a
first real job: submit it, follow it and get its output.

<a id="five-minute-start"></a>

## 1. Try it on one laptop

Follow the [README quick start](../README.md#quick-start) to build `myce` and
run a real CPU command and a command on fake GPU inventory. Continue from
that checkout.

Try your own command with `./myce dev -- ./myce run -- echo hello`. The
temporary cluster needs no installed configuration.

For a fresh project with an input file, its own command and an output folder,
follow the [six-step project journey](../skills/mycelium/setup-project.md#try-a-fresh-project-on-a-laptop).

## 2. Run it on two machines

You need two Linux or Apple Silicon Mac computers on the same local network, and
you need to know the hub's local address (HUB_IP, for example from
`ipconfig getifaddr en0` on a Mac or `hostname -I` on Linux). Pick one of two
routes:

- **Try it in terminals** (below): no installation and no shared drive. Jobs run
  while the terminals stay open.
- **Install it for good:** the queue and workers run as background services,
  start automatically and recover on their own. Workers can join without a
  shared drive. The README's
  [setup prompt](../README.md#set-it-up-on-your-computers) has your coding agent
  follow [operations](operations.md) steps 0 to 7. Use
  [`myce invite`](operations.md#4-add-each-other-machine) to join more machines.

### Try it in terminals

Use this on a trusted home or office network only: clients reach the queue over
plain HTTP, and the fleet token is the only lock.

**On the hub**, in the `mycelium` checkout from step 1, create a private
settings file holding a new random token and the hub's address, then start the
queue on that address:

```sh
umask 077
printf 'MYCE_TOKEN=%s\nMYCE_QUEUE=http://HUB_IP:7331\n' "$(openssl rand -hex 32)" > mycelium.env
set -a; . ./mycelium.env; set +a
./myce queue --listen HUB_IP:7331
```

Leave it running. The queue keeps its state in `myce-state/` in this folder. If
macOS asks whether `myce` may accept incoming connections, allow it; on Linux,
open TCP port 7331 in your firewall if you run one.

**On the second machine**, get a `myce` binary built for it. Either clone and
build there as in step 1, or cross-build on the hub and copy it over, for example
`GOOS=linux GOARCH=amd64 go build -o myce-linux ./cmd/myce` (build a Mac binary
on a Mac). Copy `mycelium.env` over privately, for example with `scp`, and keep
it out of Git and chat. Then, in that folder:

```sh
set -a; . ./mycelium.env; set +a
./myce join
```

`join` connects to the queue named in `MYCE_QUEUE` and waits for work.
Mycelium detects laptops automatically and lends them when idle, plugged in
and cool. To have the hub run jobs too, start another
`./myce join --name hub` there, in a second terminal and its own folder, after
loading `mycelium.env` the same way.

From any machine with `mycelium.env` loaded, check that the worker joined:

```sh
./myce status
```

Each worker appears as a `hypha` line with its CPUs, memory and GPUs, and
`available for work` when it can take a job. Press Ctrl-C in a terminal to stop
that process. Delete `mycelium.env` from each machine when you're done; anyone
who has it can run commands on your machines.

## 3. Run a first real job

From an installed client or a terminal with the private settings loaded:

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
| Model servers and helper processes | [Services](services.md) |
| Priority, fairness and placement | [Scheduling](scheduling.md) |
| Install as services, add machines, upgrade, recover | [Operations](operations.md) |
| Checkpoint retention | [Resumable jobs](files.md#resumable-jobs) |
| What status fields mean | [Status](status.md) |
| What a job can and can't reach on a machine | [Native isolation](native-isolation.md) |
| Building and testing Mycelium itself | [Development](development.md) |
| What gets fixed next, and in what order | [Plan](plan-magical.md) |
| How the queue core rewrite is built and swapped | [Queue core design](design-queue-core.md) |
| Qualifying a NAS to hold the shared queue database | [NAS qualification](shared-queue-nas-qualification.md) |

For Python, install `./clients/python` into your project's Python 3.10+
environment. The optional `[yaml]` extra adds YAML job files; submitting a
plain dict doesn't need it. See the
[package API](../clients/python/README.md).
