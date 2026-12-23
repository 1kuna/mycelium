# Mycelium

**Turn the computers you already own into one big computer.** Hand Mycelium a
job and it runs on whichever of your machines is free and has the right hardware.

## Quick start

Try it on one laptop with Git and [Go](https://go.dev/dl/) 1.26.7+ on macOS or
Linux. No GPU needed: the GPUs are pretend, but the jobs really run.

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
<job-id> succeeded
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
- **Keep the computers you use responsive.** Mark a machine as in daily use and
  it only takes work while you're away.
- **Pick up where a job left off.** Jobs that save checkpoints can stop and
  resume, even on another machine.
- **Use what you have:** Nvidia, Intel or Apple GPUs, or just CPUs, on Linux
  and Apple Silicon Macs.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/how-it-works-dark.svg">
  <img alt="Your machines (a desktop, a mini PC, a laptop and a server) join one Mycelium. Each job you send goes to a free machine with the right hardware." src="docs/assets/how-it-works.svg">
</picture>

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
./myce run -- echo hello
```

The first two commands install the queue and a worker as background services
that start by themselves. Once the worker has checked in, usually within
seconds, `status` says `1 of 1 hyphae available` (a hypha is a machine that
runs jobs), and the job prints `hello`. If macOS asks to let `myce` find devices on your local network, allow
it. On Linux, run `sudo loginctl enable-linger $USER` once so the services keep
running after you log out. To remove everything, run `./myce uninstall`, then
`./myce uninstall --role queue`, which also deletes the queue's jobs.

Run `./myce watch` to see it live in a browser: every computer as one body, the
work moving through it, and what happens when a computer joins or goes.

To add more computers, follow [run it on two machines](docs/START-HERE.md#2-run-it-on-two-machines).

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

[`examples/`](examples) has callers, scenarios and a starter extension, and
[`env/`](env) has environment recipes.
