# Mycelium

**Turn the computers you already own into one big computer.** Hand Mycelium a
job and it runs on whichever of your machines is free and has the right hardware.

- **What it is:** one program, `myce`, that runs on your own Linux computers and
  Apple Silicon Macs. One of them is the hub and keeps the list of jobs. There is
  no account and no cloud service.
- **Adding a computer:** run `myce attach` on one you have, paste the line it
  prints on the new one, and say yes. Setup runs a small job on that computer
  before reporting it ready.
- **What it isn't:** it doesn't make one program use several computers at once
  unless you split the work into jobs. Jobs run as your user, so run only code
  you trust.

## Quick start

Try it on one laptop with Git and [Go](https://go.dev/dl/) 1.26.7+ on macOS or
Linux. On macOS, install the Xcode command-line tools first (`xcode-select --install`
if you don't have them). No GPU needed: the GPUs are pretend, but the jobs really run.

```sh
git clone https://github.com/1kuna/mycelium.git
cd mycelium
go build -o myce ./v7/cmd
./myce dev -- sh examples/quickstart.sh
cat quickstart-result/result.txt
```

You should see this (job IDs, state changes, warnings and timestamps vary):

```text
Mycelium dev: temporary local queue · 2 fake workers · stops when the command exits
hello from CPU
Submitted fake-GPU job <job-id>
<job-id> succeeded. Outputs verified: 1 file(s) in quickstart-result
Verified quickstart-result/result.txt
hello from Mycelium
```

The script started a temporary queue with two pretend machines, ran a CPU job,
ran a "GPU" job, downloaded its output and checked the bytes, then shut
everything down. The last line is the downloaded result.

## What it's for

- **Run any command or script** on a free machine with the hardware it needs,
  without picking the machine yourself.
- **Put idle computers to work:** builds, tests, simulations, rendering, data
  processing, model runs and training.
- **Lend personal computers by switch.** They can take work while lending is
  set to On, even while you use them.
- **Pick up where a job left off.** Jobs that save checkpoints can stop and
  resume, even on another machine.
- **Use what you have:** Nvidia, Intel or Apple GPUs, or just CPUs, on Linux
  and Apple Silicon Macs.

## How it works

<img alt="Your machines (a desktop, a mini PC, a laptop and a server) join one Mycelium. Each job you send goes to a free machine with the right hardware." src="docs/assets/how-it-works.svg">

One machine that stays on is the hub. It runs the queue: one Go binary and one SQLite file.
Each participating machine runs a worker that reports its CPU, memory and GPUs
and pulls the most important job it can run. The queue host can run a worker too. Jobs say what they need, not where to
run. If the queue restarts, queued and running batch jobs survive and workers
reconnect; in-flight model calls fail and are retried by the caller. There's no peer network or cluster database to manage.

Every feature has to work on a laptop with no GPU. `myce dev`, used in the
quick start, runs the real queue and command runner with pretend GPUs, and the
test suite uses it the same way.

<a id="set-it-up-on-your-computers"></a>

## Install it

You need Linux or an Apple Silicon Mac, with working drivers for any GPU. Start
with one computer that stays on, in the folder where you built `myce`:

```sh
./myce install queue
./myce install worker
./myce status
./myce run --portable=false --wait -- echo hello
```

The first two commands install the queue and a worker as background services
that start by themselves. Once the worker has checked in, usually within
seconds, `status` says `1 of 1 hyphae available` (a hypha is a machine that
runs jobs), and the job prints `hello`. On Linux they keep running after you log
out; if this computer doesn't allow that, install prints the one command that
does. To remove everything, run `./myce uninstall`, then
`./myce uninstall --role queue`, which also deletes the queue's jobs.

On Linux without a user service manager, add `--foreground` to each install
command. Start the queue and worker in separate terminals with the commands
each install prints. Keep those terminals open while the hub is in use.

Run `./myce status --sections machines` to see each worker's startup checks.
`isolated_python_builds` shows whether the worker can isolate Python package
builds, or gives the missing prerequisite. `npm_cache_protection` shows
whether it can keep a shared npm cache read-only. On Linux, these features
require [bubblewrap](docs/native-isolation.md), and bounded Python build
storage also needs FUSE and ext4 tools. Plain CPU commands can run without
these package build features.

To update this installation, follow [the source upgrade steps](docs/operations.md#update-a-single-hub-built-from-source).

Third-party notices ship with releases and are available via `myce version --licenses`.

### Add a computer

On the hub, or any computer that is already in, run:

```sh
./myce attach
```

It prints one line. Paste it into a terminal on the new computer, on the same
network:

```text
Paste this line into a terminal on the new computer:

  curl -fsSk --pinnedpubkey 'sha256//…' https://192.0.2.10:7332/attach | sh -s 42318907

Waiting for it. Ctrl-C stops.

kestrel (linux/arm64, 8 CPUs, 16 GB)
Attach it? [Y/n]
```

Say yes, and the new computer starts taking work. If a Mac asks to let `myce` find
devices on your local network, click Allow. The line gets `myce` from your
hub, not from the internet, and works only with your hub's key. The new computer
needs `curl`, which Macs and most Linux systems have, and nothing else.

If the hub lists several network addresses, rerun `./myce attach --address HOST`
with the address the new computer can reach.

For a mix of Linux x86-64, Linux ARM64 and Apple Silicon Macs, prepare the
[hub programs from source](docs/operations.md#build-for-a-mix-of-computers)
once before adding your first computer. Every newcomer uses the same attach line.

To take a computer out, run `~/.local/bin/myce uninstall` on it, or
`./myce detach NAME` on the hub if it is gone.

Run `./myce watch` to see it live in a browser: every computer as one body, the
work moving through it, and what happens when a computer joins or goes.

### Or let your coding agent do it

Open Claude Code, Codex or another coding agent on the computer that should be
the hub, and paste this:

```text
Set up Mycelium on my computers. Clone https://github.com/1kuna/mycelium,
then read docs/operations.md and follow its setup steps. Ask me which
computer is the hub and which others to add. Show me every install plan
before running it, and never print or commit the secret token.
```

The agent installs the hub, adds each machine, checks that each one shows up,
and runs a test job. The computers need to share a local network. A shared
network drive is optional.

If a worker also runs your coding agents, [mark it as an agent host](docs/operations.md#shared-orchestration-hosts)
to send ordinary jobs elsewhere first.

<a id="how-ready-it-is"></a>

## Supported systems

Run CPU or accelerator work on Linux and Apple Silicon Mac workers. Browse
[isolation limits](docs/native-isolation.md) before submitting code you don't
trust. The [approved design](docs/design-proposal.md#scope-and-later-work)
lists supported scope and deferred work.

## Learn more

- [Start here](docs/START-HERE.md) to submit and follow a job. Its
  [docs index](docs/START-HERE.md#where-to-go-next) links to adapters, files,
  checkpoints and operations.
- [Design](docs/design-proposal.md) and [decisions](docs/DECISIONS.md)
- [Develop and test Mycelium](docs/development.md) from a local checkout.
- [Agent skill](skills/mycelium/SKILL.md): how a project's agents use Mycelium;
  `myce skill install` installs the copy matching your `myce` release

[`examples/`](examples) has the quick start, and
[`docs/examples/run-anywhere/`](docs/examples/run-anywhere) is a complete small project.

## License

Mycelium is available under the [MIT License](LICENSE).
Three build files are the exception: `deploy/guest-freezer-track.c`,
`deploy/guest-freezer.sh` and `deploy/guest-kernel.patch` change CRIU and Linux and
are under [GPL-2.0](deploy/GPL-2.0.txt). They aren't linked into Mycelium.
See [their source and build steps](deploy/README.md#gpl-files).
