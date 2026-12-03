# Mycelium for the macOS menu bar

A switch for lending your own Mac to your fleet, and one number for how much
of it the fleet is using (#2682, MY-72). It's off after every restart. On
lends the Mac fully: your own use of it doesn't pause or move the work. Off is
the only thing that takes the work away.

| On | Off |
| --- | --- |
| ![On, light](screenshots/on-light.png) | ![Off, light](screenshots/off-light.png) |
| ![On, dark](screenshots/on-dark.png) | ![Off, dark](screenshots/off-dark.png) |

## Build and install

Needs macOS 14 or later and the Xcode command-line tools.

```sh
cd apps/macos-menubar
make install
```

`make install` builds `Mycelium.app`, copies it to `~/Applications` and opens
it. `make` alone only builds `build/Mycelium.app`, and `make test` runs the
tests. The app gets a local ad-hoc signature, which is enough to run it on the
Mac that built it. It isn't Developer ID signed or notarised yet.

The app opens at login (through `SMAppService`); the worker doesn't. Install
the worker on a personal Mac with `--personal`, so it never starts at login and
only the switch starts it:

```sh
myce install worker --personal
```

## What it shows

- **Menu bar:** a small ring. Off is an empty ring. On fills the ring to the
  share lent and puts the number beside it. A dot in the middle means it's
  switching.
- **The control:** Off and On; a laptop also shows **Lid closed**, which is
  disabled for now (see below).
- **On:** the share of this Mac that's working for the fleet, in one big
  number, and the last hour of it. Under that, CPU cores, GPU and memory, then
  the jobs running here, with their project and how long they've run.
- **Status page** opens the fleet's web status page; **Quit** quits the app
  and leaves the worker as it is.

The share is the busiest of CPU, GPU and memory, since that's what you give
up. The history lives only in the running app.

## How it works

- **State.** launchd is the truth. Every few seconds the app reads
  `launchctl list`: the worker's launch agent (`local.mycelium.worker`) is
  either running or not, and that's what the control shows. After a restart a
  personal worker isn't running, so the Mac is Off.
- **On** runs `launchctl kickstart gui/UID/local.mycelium.worker`. The worker
  joins and takes work at its next check-in.
- **Off** runs `myce leave --now`: resumable work saves and moves to another
  machine, the rest is requeued, and the worker exits. A personal launch agent
  restarts only after a crash, so it stays down.
- **Usage** comes from OS counters for the worker, the per-attempt custodians
  launchd runs for it (`local.mycelium.attempt.*`) and all their descendants:
  CPU time and memory footprint from libproc, and GPU time from each Metal
  client's `accumulatedGPUTime` in the IORegistry. None of it needs admin
  rights.
- **Jobs** come from `myce status --json`, filtered to this Mac's host. It's
  read only while lending or while the popover is open.

The app talks to Mycelium only through `myce` and launchd. It never reads
Mycelium's config files, tokens or database. `myce` is found through
`MYCE_BIN`, then `PATH`, then `~/.local/bin`, `/opt/homebrew/bin` and
`/usr/local/bin`.

## Lid closed: not available yet

The design's middle choice lends only while the lid is closed and the Mac is
on power. A Mac without an external display sleeps when its lid closes, and no
supported API prevents that: the macOS SDK documents
`kIOPMAssertionTypePreventSystemSleep` as deprecated and "not supported in any
OS X releases", and the supported `kIOPMAssertPreventUserIdleSystemSleep` still
allows sleep on lid close. The choice is shown disabled, with a `TODO(#2682)`
on `LendMode.lidClosed`, until a supported way exists.

## Tests and screenshots

`swift test` covers the state the control shows, `launchctl list` parsing,
`myce status` filtering, the usage arithmetic on real processes, and renders
the popover through AppKit in light and dark. To refresh the screenshots:

```sh
MYCE_SCREENSHOTS=screenshots swift test --filter PopoverSnapshotTests
```
