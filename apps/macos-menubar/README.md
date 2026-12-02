# Mycelium for the macOS menu bar

A small menu-bar app that shows, at a glance, what your Mac is doing for your
fleet, and lets you take it back with one click. It's phase 5 of the
[seamless-membership design](../../docs/design-seamless-membership.md) (MY-65).

![Lending, with one job running](screenshots/1-lending.png)

## Build and install

Needs macOS 14 or later and the Xcode command-line tools.

```sh
cd apps/macos-menubar
make install
```

`make install` builds `Mycelium.app`, copies it to `~/Applications` and opens
it. `make` alone only builds `build/Mycelium.app`, and `make test` runs the unit
tests. The app gets a local ad-hoc signature, which is enough to run it on the
Mac that built it. It isn't Developer ID signed or notarised yet.

The app opens at login by default (through `SMAppService`); untick **Open at
Login** in its menu to stop that. It has no Dock icon.

## What it shows

| Icon | State | Meaning |
| --- | --- | --- |
| Connected nodes, with a count | **Lending** | You're away and the Mac takes work. The number is how many jobs run here. |
| Person | **Yours** | You're using the Mac, so nothing new starts. |
| Snowflake, with a count | **Yours · frozen** | Jobs are paused in place until you step away (phase 1a). |
| Moon | **Not now** | You switched lending off. Running jobs finish; nothing new starts. |
| Plug, thermometer or chip | **On battery / Cooling down / Busy** | The Mac is holding back by itself until it's plugged in, cool or has memory to spare. |
| Pause | **Paused** | Someone paused this Mac from the fleet. The menu leaves that alone. |
| Crossed-out globe | **Offline** | The fleet doesn't answer, or this Mac's worker isn't running. |
| Dashed circle | **Not joined** | This Mac isn't in a fleet yet. **Join This Mac…** adds it. |

The menu adds one plain sentence about the state, the jobs on this Mac (name,
project and how long they've run), the **lending switch**, **Join This Mac…**
when it isn't joined, and **Open Status Page** (the fleet's web status page).

| | | |
| --- | --- | --- |
| ![Not now](screenshots/2-not-now.png) | ![Yours](screenshots/3-yours.png) | ![Yours, two frozen jobs](screenshots/3b-yours-frozen-phase1a-preview.png) |
| ![Paused from the fleet](screenshots/4-paused-by-fleet.png) | ![On battery](screenshots/5-on-battery.png) | ![Not joined](screenshots/6-not-joined.png) |
| ![Join This Mac](screenshots/7-join-window.png) | ![Offline](screenshots/8-offline.png) | |

## How it works

The app talks to Mycelium only through the installed `myce` command, the same
way you would. It never reads Mycelium's config files, tokens or database, and
it never shows a credential.

- **Reading.** Every 5 seconds (every 2 while the menu is open) it runs
  `myce status --json` and `myce host status HOST`. The status JSON's `local`
  field names this Mac's installed worker host and the queue address whose root
  serves the status page.
- **Not now** runs `myce host off HOST --reason "owner chose Not now in the
  menu bar"`: running jobs finish and nothing new starts. **Lend again** runs
  `myce host on HOST`, and only when that reason is the current one, so the
  menu never turns on a host someone else turned off. An explicit production
  `start_by` can still expire while lending is off. The previous release's
  app, which drains and resumes, keeps working for one release.
- **Join This Mac…** takes the one line `myce invite` prints on a fleet machine.
  It runs only a line of exactly that shape whose script enrolls a worker. The
  line goes to the shell's standard input and is never shown, logged or saved.
- The state model lives in `Sources/MyceliumMenuCore` and has unit tests built
  from real `myce dev` output. Phase 1a's `frozen: owner active` wording is
  already mapped to **Yours · frozen**.

`myce` is found through `MYCE_BIN`, then `PATH`, then `~/.local/bin`,
`/opt/homebrew/bin` and `/usr/local/bin`. The host comes from
`MYCE_MENUBAR_HOST` (or `defaults write local.mycelium.menubar host NAME`),
then from the installed worker, then from this Mac's host name.

## Try it with `myce dev`

With `myce dev`, fake workers run on a host named `dev-host`:

```sh
myce dev -- sh -c 'myce run --detach -- sleep 600; MYCE_MENUBAR_HOST=dev-host apps/macos-menubar/build/Mycelium.app/Contents/MacOS/Mycelium'
```

`myce dev` workers are dedicated machines without owner signals, so **Yours**
and **On battery** can't come from them. Those screenshots replay real
`myce dev` JSON with only the worker's reason changed to the wording the worker
uses (`waiting for owner idle recovery`, `frozen: owner active`, `on battery`).
All the others were taken against a live `myce dev` session. Not now and Lend
again were clicked in the app.
