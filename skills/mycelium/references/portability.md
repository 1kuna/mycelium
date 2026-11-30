# Make a job portable

Detail for "Run anywhere" in [the guide](../SKILL.md#2-run-anywhere). Each section
removes one kind of restriction. Start with the one `myce portability` names.

## Read the portability report

```sh
myce portability                                              # what the fleet has
myce portability --adapter .mycelium/adapter.yaml --entry NAME  # what this entry covers
myce spec check --resolve --entry NAME .mycelium/adapter.yaml   # which machines can take it now
```

The entry report prints one block per observed `os/arch/platform` target.
Read these fields:

- `authored=`: `unrestricted targets` means the entry has no `targets`, which
  is what you want. `included` means an authored target lists it. A kind your
  targets leave out is a gap to close.
- `environment coverage=`: `unknown` means no lock has proven this target.
  The bullet lines under the block name the lock file and package target to add
  (for example `linux-aarch64`).
- `Requirement backend:...: unknown reason`: the entry restricts placement to
  that backend or a host without an authored reason. Remove the restriction, or
  record the hard requirement (see [Hard requirements](#hard-requirements)).

The resolve preview lists each eligible worker and names any missing input or
environment, with the side that must fix it. Both commands are read-only:
nothing is submitted, built or reserved. An eligible target is not proof your
program works there; the first real run on a new machine type is. A waiting
job's portability hint names an idle platform with room if you add and qualify
a target or variant.

Resolve and submission with `require_target` check whether the sized job fits
the host RAM and device allowances with the pools empty. Current memory room
can delay dispatch of an eligible job. If every eligible pool is too small,
resolve shows the capacity mismatch and submission refuses with
`no_qualified_target`.

## CPU work

For a non-production CPU entry with a project uv or Pixi lock, set
`advanced: {portable: true}` and omit `targets` to discover the machine types the lock
covers, accelerator hosts included. The declaration covers the full payload.
Every managed sidecar must cover a target too. If a member's lock coverage
is unknown, use explicit verified targets. Restrictions usually come from
one of these, in rough order of frequency:

- **Authored targets or host lists.** Delete `targets`, `allowed_machines` and
  `excluded_machines` unless they record a [hard requirement](#hard-requirements).
- **A single-platform Pixi lock.** List every platform in `pixi.toml`, run
  `pixi lock` (Pixi 0.81.0 or later), and commit both files:

  ```toml
  [workspace]
  platforms = ["linux-64", "linux-aarch64", "osx-arm64"]
  ```

- **A uv lock without explicit platform pairs.** Put the pairs in
  `pyproject.toml`, run `uv lock` and commit both files. The resulting
  `supported-markers` determine discovery coverage. Check it with
  `myce spec check --resolve --entry NAME .mycelium/adapter.yaml`.

  ```toml
  [tool.uv]
  environments = [
    "sys_platform == 'linux' and platform_machine == 'x86_64'",
    "sys_platform == 'linux' and platform_machine == 'aarch64'",
    "sys_platform == 'darwin' and platform_machine == 'arm64'",
  ]
  ```

- **System Python or host-installed tools.** The resolve preview flags a bare
  `python3` because its version and packages differ by host. Declare a lock so
  every machine gets the same interpreter and packages:
  `environment: {lock_file: uv.lock, python: "3.12"}` (with `pyproject.toml`
  beside it). Regenerate the lock with `uv lock` after changing
  `pyproject.toml`, and commit both. List any remaining PATH executables in
  `needs.tools` so placement skips machines without them.
- **OS-specific commands and paths.** Replace `brew`, `open`, BSD-only flags
  such as `sed -i ''`, and absolute paths like `/opt/homebrew` or `/Users/...`
  with portable code or tools from the lock. Read inputs and write outputs
  relative to the job's working directory.

Give builds and test suites `class: test` (or `ci`). A shared interactive
host can prepare a locked Pixi or uv environment and run a fitting plain CPU
command when no ordinary host can take it. Owner pressure defers or pauses
preparation and can stop and requeue running work.

## Accelerator work

Accept every backend your code can use. `needs: {platform: any}` takes any
accelerator; `needs: {platform: {required: [cuda, metal]}}` takes a subset.
Read the reserved device from `MYCE_DEVICE` (`cuda:0`, `xpu:0`, `mps` or, under
CPU fallback, `cpu`) instead of hard-coding one:

```python
import os, torch
device = torch.device(os.environ.get("MYCE_DEVICE", "cpu"))
```

One lock can serve all three accelerator families when the packages allow it.
With uv, list the OS/architecture pairs and route packages by marker; the
[run-anywhere example](https://github.com/1kuna/mycelium/tree/main/docs/examples/run-anywhere)
is a complete PyTorch entry for CUDA, XPU and Metal:

```toml
[tool.uv]
environments = [
  "sys_platform == 'darwin' and platform_machine == 'arm64'",
  "sys_platform == 'linux' and platform_machine == 'x86_64'",
  "sys_platform == 'linux' and platform_machine == 'aarch64'",
]
```

To run a portable entry on one platform for a single run, such as a
benchmark, narrow it at submission with `myce run --entry NAME --platform
cuda`; the entry itself stays portable.

GPU work waits for a GPU by default. When CPU results are acceptable too, set
`advanced: {allow_cpu_fallback: true}` on a plain command; the job then runs on
CPU when no GPU fits and receives `MYCE_DEVICE=cpu`. Extension work declares a
`cpu` variant instead.

## Variants for different implementations

When the fast path differs by backend (CUDA kernels, MLX on Metal, an XPU
build, a CPU fallback), register each implementation as a variant of one
extension, with its own target, resources, environment and native check.
Mycelium picks whichever qualified variant fits a free machine.
`myce portability --extension NAME@VERSION --project NAME` lists the targets
still uncovered and what each needs. Each new variant needs its own output
check, and output parity before production use (MY-19). See
[install and qualify](https://github.com/1kuna/mycelium/blob/main/docs/adapter.md#install-and-qualify)
and [submit: needs, targets and variants](submit.md#needs-targets-and-variants).

## Coverage findings

The first time an untargeted entry runs on a machine type where its recipe has
never succeeded, a failure there is a **coverage finding**, not your job's
failure. The queue skips that type for the entry and requeues the job
elsewhere. `myce status JOB_ID` shows the finding in `entry_coverage.findings`
with the type and the fix. Fix it: the skip stays until the recipe changes, so
an ignored finding quietly shrinks your job's fleet. Any change to the command,
lock, tools or platform clears the skips and the next run tries those types
again. See [entries without targets](https://github.com/1kuna/mycelium/blob/main/docs/adapter.md#entries-without-targets).

## Hard requirements

Restrict placement only for a real software or hardware requirement:
CUDA-only kernels, Darwin developer tools, qualifying or benchmarking one
physical device, or an owner-approved dedicated machine. Capacity, urgency, a
past incident, cached files or a familiar machine are not requirements.
Record the reason beside the restriction:

```yaml
advanced:
  requirement_reasons:
    backend:cuda: Uses custom CUDA kernels with no XPU, Metal or CPU build yet.
```

Keys are `host`, `device` or `backend:PLATFORM`. A reason explains a
restriction; it does not remove the gap. Open an issue in your project to
port the work, so the restriction has an owner. Production entries keep
explicit targets until output parity is accepted for each machine kind
([placement restrictions](submit.md#explicit-placement-restrictions)).
