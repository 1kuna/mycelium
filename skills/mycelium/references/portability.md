# Make a job portable

Detail for "Run anywhere" in [the guide](../SKILL.md#2-run-anywhere).

```sh
myce portability                                                # what the fleet has
myce portability --adapter .mycelium/adapter.yaml --entry NAME  # what this entry covers
myce spec check --resolve --entry NAME .mycelium/adapter.yaml   # which machines can take it now
```

The entry report prints one block per `os/arch/platform`. `authored=unrestricted
targets` is what you want. `environment coverage=unknown` means no lock covers
that target; the lines below name what to add. `unknown reason` means a
restriction with no recorded reason. All three commands are read-only.

## CPU work

For a CPU entry with a uv or Pixi lock, set `advanced: {portable: true}` and
omit `targets`. Usual restrictions, most common first:

- **Authored targets or host lists.** Delete `targets`, `allowed_machines`
  and `excluded_machines` unless they record a hard requirement.
- **A single-platform Pixi lock.** List every platform in `pixi.toml`, run
  `pixi lock` and commit both:

  ```toml
  [workspace]
  platforms = ["linux-64", "linux-aarch64", "osx-arm64"]
  ```

- **A uv lock without platform pairs.** Add them to `pyproject.toml`, run
  `uv lock` and commit both:

  ```toml
  [tool.uv]
  environments = [
    "sys_platform == 'linux' and platform_machine == 'x86_64'",
    "sys_platform == 'linux' and platform_machine == 'aarch64'",
    "sys_platform == 'darwin' and platform_machine == 'arm64'",
  ]
  ```

- **System Python.** Declare `environment: {lock_file: uv.lock, python: "3.12"}`
  so every machine gets the same interpreter and packages.
- **OS-specific commands and paths.** Replace `brew`, `sed -i ''` and
  absolute paths with portable code; read and write relative to the job's
  folder.

Give builds and test suites `class: test` or `ci`.

## Accelerator work

Accept every backend your code can use: `needs: {platform: any}`, or
`needs: {platform: {required: [cuda, metal]}}` for a subset. Read the device
from `MYCE_DEVICE` (`cuda:0`, `xpu:0`, `mps` or `cpu`):

```python
import os, torch
device = torch.device(os.environ.get("MYCE_DEVICE", "cpu"))
```

The [run-anywhere example](https://github.com/1kuna/mycelium/tree/main/docs/examples/run-anywhere)
is one uv-locked PyTorch entry for CUDA, XPU and Metal. `myce run --entry NAME
--platform cuda` narrows one run, such as a benchmark, without changing the
entry. `advanced: {allow_cpu_fallback: true}` lets GPU work run on CPU when no
GPU fits.

When the fast path differs by backend, register each implementation as a
variant of one extension; Mycelium picks whichever qualified variant fits.
`myce portability --extension NAME@VERSION --project NAME` lists uncovered
targets. See [install and qualify](https://github.com/1kuna/mycelium/blob/main/docs/adapter.md#install-and-qualify).

## Coverage findings

When an untargeted entry first fails on a machine type where it never
succeeded, that is a coverage finding, not your job's failure: the queue skips
that type and requeues elsewhere. `entry_coverage.findings` in status names the
type and the fix. Fix it; the skip shrinks your job's fleet until the command,
lock, tools or platform change.

## Hard requirements

Targets, host lists and device selectors are preferences. Make one a hard pin
only for architecture or data residency, and say why:

```yaml
targets: [{os: linux, arch: amd64, platform: cuda}]
advanced:
  requirement_reasons:
    platform: "architecture: custom CUDA kernels with no XPU, Metal or CPU build yet"
```

Keys are `host`, `device`, `target` or `platform`; values start with
`architecture:` or `data_residency:`. Open an issue in your project to port
the work, so the pin has an owner.
