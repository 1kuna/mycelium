# Make a job portable

Detail for "Make the job portable" in [the guide](../SKILL.md#make-the-job-portable).

```sh
myce portability --all --summary          # every entry against observed fleet kinds
myce portability --all --json             # detailed reports keyed by entry
myce portability --entry NAME             # which machine kinds this entry covers
myce run --resolve --entry NAME --summary # eligible targets and tools still to verify
```

Preview the intended run with the same `--input DEST=PATH`, `--platform`,
class, priority and arguments. For example,
`myce run --resolve --entry report --input data=orders.csv -- --month 5`
checks eligibility without uploading the files or creating a job. Use
`client.run_entry("report", mode="resolve", inputs={"data": "orders.csv"}, args=["--month", "5"])`
in Python. As with ordinary commands, the queue receives metadata, arguments
and lock data. Keep credentials out of arguments and Mycelium's private
caller files out of inputs and source. Leave out completion options and
submission keys.

The summary lists entries with identical advice together. Use `--all --json` for separate reports.
If an entry reports a missing lock, check its path from the project root.
Run `uv lock` beside `pyproject.toml` or `pixi lock` beside `pixi.toml` as appropriate.
An invalid entry makes the command exit nonzero. Read its error on stderr and
the other entries on stdout, then repeat `myce portability --all --summary`.

These checks use `.mycelium/adapter.yaml`, including local variants before their first submission. For another adapter, pass `--adapter FILE` to `myce portability` or `myce run --resolve`. Preview freezes a temporary local copy and removes it when the check finishes.

Fix variant and lock gaps on machines the project permits. An owner can restrict classes such as `production` and `deadline` to approved machines while allowing experiments to use other eligible machines. Resolve reports the rule that excluded each host. Verify an entry with the project and class you intend to submit. [Project placement policy](https://github.com/1kuna/mycelium/blob/main/docs/scheduling.md#job-priority-and-owner-policy)

An eligible route meets the machine requirements. Check `targets[].resource_wait` for current limits on RAM, cores, cards or storage. For example, owner usage can leave less allocatable RAM than the operating system reports free. Resolve takes no reservation. A build, native check or higher-priority job can still delay launch. For a safe test input, run `myce run --entry NAME --platform PLATFORM --out DIR`, check the actual target in the receipt, and compare results. A qualified extension passed its own check. Verify output parity separately. An offline machine may already have a working variant.

A pending build can be the main environment or a sidecar. For a registered
extension, use the reported native check command with a fresh key and an
available host from `myce status`. Keep that key for a retry. CPU checks
use `--gpu cpu`. For an accelerator, supply the matching device ordinal
from that host. Skip unavailable devices, policy holds and blocked cards.
A qualified card can still be blocked by an entry's pin or resource needs.
If a tool is missing, package it with the variant or ask the host owner to
provide it on PATH. Keep `needs.tools` for tools the worker must supply.

For registered extensions and adapter variants, the summary and `--all --json`
show parity per observed OS, architecture and platform. `recorded` means the
project approved that kind for the extension name, across versions. Check
`myce parity list --project PROJECT` for the evidence. `missing` calls for
comparison and `unknown` means the execution target is incomplete.

Preview a production entry with
`myce run --entry NAME --resolve` and its intended inputs. If the result is
`parity_required`, check the named execution kind. A working native check
alone cannot approve production. A queued job can wait under its existing ID.

For production, compare outputs on the new kind of machine. Verify
`execution_target` on the successful physical job and record the evidence
with `myce parity add --project PROJECT --work extension:NAME --evidence JOB_ID`.
The queue derives the exact kind from the grant. Keep production targets
explicit and limited to the kinds you verified.
[Production approval by kind](https://github.com/1kuna/mycelium/blob/main/docs/scheduling.md#production-approval-by-kind-of-machine)

## CPU work

A CPU entry with a uv or Pixi lock runs wherever the lock resolves. Widen it:

- **List every platform in the lock.** For Pixi, set `platforms = ["linux-64", "linux-aarch64", "osx-arm64"]` under `[workspace]` in `pixi.toml`, run `pixi lock` (0.81.0 or later) and commit both. For uv, add the platform pairs and run `uv lock`:

  ```toml
  [tool.uv]
  environments = [
    "sys_platform == 'linux' and platform_machine == 'x86_64'",
    "sys_platform == 'linux' and platform_machine == 'aarch64'",
    "sys_platform == 'darwin' and platform_machine == 'arm64'",
  ]
  ```

- **Lock the interpreter.** `environment: {lock_file: uv.lock, python: "3.12"}` gives every machine the same Python.
- **Keep package hashes.** Use `uv.lock` or generate SHA-256 hashes with `uv pip compile --generate-hashes`. Without them, an ephemeral job reuses an environment only when every package is an exact PyPI or PyTorch pin, a wheel link there, or a full Git commit over HTTPS. Any other lock installs for every attempt.
- **Write portable commands.** Replace `brew`, `sed -i ''` and absolute paths; read and write relative to the job's folder. List installed tools you rely on in `needs.tools`.

## Accelerator work

List every backend the code runs on, and read the device at run time:

```yaml
needs: {platform: [cuda, xpu, metal, cpu]}
```

```python
import os, torch
device = torch.device(os.environ.get("MYCE_DEVICE", "cpu"))
```

`platform: any` accepts every accelerator. `advanced: {allow_cpu_fallback: true}` adds CPU to a GPU entry. `myce run --entry NAME --platform cuda` narrows one run, such as a benchmark, without changing the entry, and keeps it on that maker's GPUs. The [run-anywhere example](https://github.com/1kuna/mycelium/tree/main/docs/examples/run-anywhere) is one uv-locked PyTorch entry for CUDA, XPU and Metal.

### GPUs you did not write for

A PyTorch job locked with `uv.lock` or `requirements.txt` for `cuda` or `xpu`
also gets derived variants for the other GPU makers. You change nothing.
They are used only after a check. When `myce status JOB_ID` says a job could use an idle GPU
of another maker, run the command it names, once for each kind of program:

```
myce check JOB_ID              # every GPU maker it can be rebuilt for
myce check JOB_ID --on metal   # Apple only
```

It is a low-priority job that runs the program as written and rebuilt on room other work leaves,
and compares the output files. `myce wait CHECK_ID` prints the verdict. After a match, jobs
like it use those GPUs by themselves, until you run `myce check JOB_ID --withdraw` or the program
changes. Then ask again. Private and production work is never checked.
`MYCE_PLATFORM`, `MYCE_DEVICE` and `torch.cuda` or `torch.xpu` still name the GPU you wrote for.

To let a check match, write the answer to output files as JSON, NumPy,
safetensors, WAV, PNG or text; keep timings, paths and dates out of them; and
make runs repeatable. `{"done": true}` proves nothing: the files need at least a few measured figures or a sentence of text. A job whose answer depends on random numbers drawn on the GPU stays on the GPU it was written for.
Declare your own variant when you have one: it is used instead. Production jobs, and jobs compared against a `reference`, never use a derived variant.
If a form is found wrong later, `myce status --project PROJECT` lists the finished jobs that `must not be used` and how to run each again as written.

An extension's derived variants must pass its own `checks.qualification` and baseline on each card first. To make that possible:

- Declare every environment the program uses in `environments`. One built by hand on a machine can't be rebuilt elsewhere.
- Bring models as declared inputs or public downloads, not a folder that must already exist on one machine.
- Have the check write its numbers, with `measure: numeric` and a tolerance. An exact baseline, or a hash of times or confidences, passes only on the GPU it was recorded on.

## A variant per backend

When the fast path differs by backend (another environment, binary or command), give the entry one `variants` item per target. Each variant is a complete recipe with its own environment, command, qualification check and recorded baseline, and Mycelium runs whichever qualified variant fits first:

```yaml
entries:
  embed:
    outputs: {out.json: results}
    variants:
      - target: {os: linux, arch: amd64, platform: xpu}
        needs: {memory_gb: 6}
        execution: {main: {command: [sh, '{extension}/run-xpu.sh']}}
        checks: {qualification: [sh, '{extension}/check.sh']}
        baselines:
          extension:embed: {input: baseline/in.json, output: baseline/out.json, measure: numeric, relative: 0.001, native: XPU fp16, variation: five repeated runs}
      - target: {os: darwin, arch: arm64, platform: metal}
        # same shape: needs, execution, checks, baselines
```

For a variant that uses installed tools and bundled scripts, list the
executables in `needs.tools` and omit the environment. Mycelium still runs
the qualification check. Record each baseline on hardware that runs the
work natively. Use `exact`
for bytes or `numeric` for equal-length, nonempty JSON arrays of finite
numbers. A missing or quoted value fails the numeric check. Set tolerances
from measured variation. See [install and qualify](https://github.com/1kuna/mycelium/blob/main/docs/adapter.md#install-and-qualify).

## Pins

Mycelium chooses the machine. Pin only for architecture or data residency, and say why:

```yaml
advanced:
  pin: {target: linux/amd64/cuda, reason: "architecture: custom CUDA kernels with no XPU, Metal or CPU build yet"}
```

A pin names one `host`, `device` or `target` (`os/arch/platform`); its reason starts with `architecture:` or `data_residency:`. Open an issue in your project to port the work, so the pin has an owner. Waiting, urgency or a familiar machine are not reasons.

## Smoke-test the frozen source

`myce spec check --smoke --entry NAME .mycelium/adapter.yaml -- CMD` stages the worker's source and inputs in a temporary folder and runs one command offline, to catch files missing from the source scope. For locked dependencies, pass `--package-cache DIR` before the adapter path and fill `DIR/npm`, `DIR/uv`, `DIR/pixi` (and uv-managed Pythons in `DIR/python`) with the tool first. Smoke fails on a cache miss and needs no queue.

## Before you submit

Use `myce run --resolve -- ./program` to check a committed Linux or Mac binary. A universal Mac build can run on either matching Mac architecture. Incompatible workers show which build they need.

For a command such as `./measure`, commit an executable script with `#!/usr/bin/env python3` or `#!/usr/bin/env node` to use its project lock. For native builds, commit one matching source per supported backend. For example, `measure.c` supplies CPU, `measure.cu` supplies CUDA, `measure.sycl.cpp` supplies XPU and `measure.metal.mm` supplies Metal. Use `myce run --resolve -- ./measure` to see the build and missing tools for each route. Use `--gpu` or `--needs` for hard accelerator requirements. [Native builds and references](submit.md#ways-to-submit)

When repeating the command is safe, `myce run --qualify --reference result.txt=../expected.txt --summary --out ../accepted -- ./measure` tests unverified routes and runs once more on a verified route for the result. Omit `--out` for trials alone. In Python use `Client.from_installed().run_command(["./measure"], mode="qualify", references={"result.txt": "../expected.txt"}, out="../accepted")`. Use `mode="resolve"` to preview or omit the mode to run once.

Run `myce portability --all --summary` from the project root when creating or changing entries. Check each uncovered machine kind. Use `needs.platform` for a command that reads `MYCE_DEVICE`, or `variants` when commands, environments or checks differ. Lock dependencies for supported targets. Include CPU for accelerator work only if its output and performance are acceptable. Test each variant on native hardware and record justified exclusions.

Use `myce run --resolve --summary -- COMMAND ARGS` or `myce run --entry NAME --resolve --summary -- ARGS` with the intended inputs and class. Check `targets[].reason` for blockers and `resource_wait` for current constraints on an eligible route. Omit `--summary` for individual worker reports and command discovery. [Placement advice](portability.md)

For a resident pipeline, run `myce spec check --resolve pipeline.yaml`. Every stage needs a route. Read `targets[].stage` and `findings`. Use uploaded file references on stages and tasks.

## Same digits on every machine

Results computed with NumPy or SciPy can differ in the last digits between machines, because their maths library (OpenBLAS) picks its routines by processor. A Linux ARM job may run on a Mac too. When outputs must be the same bytes on every ARM Linux machine and Mac, set `OPENBLAS_CORETYPE=ARMV8` in the job's `run.env`. It made matrix-heavy jobs about 10% slower on one server and no slower on Macs. Nothing sets it for you.

## Registered extensions and production

For a registered extension, run `myce portability --extension NAME@VERSION --project PROJECT --summary`. Read each device's native check separately. Use `myce status --sections machines` to match HOST and DEVICE before running the suggested check with a fresh key. An unavailable device must wait. If automatic qualification fails after a pass, compare runtime paths in the job environment before rechecking. Ephemeral jobs have a private home directory. On no-retained-data workers a failed route stays blocked in memory until a successful recheck, fingerprint change or worker restart. `parity recorded` covers the project, extension name and machine kind. For missing parity, compare verified outputs before running the suggested `myce parity add` command.

For production, list explicit OS, architecture and platform targets whose output parity you've accepted. If a multi-variant extension waits on `parity_required`, compare the indicated kind, record approval, then repeat `myce wait` with the original IDs. Use `advanced.pin` only for a hard architecture or data residency requirement and record why. [Locks, variants, parity and smoke tests](portability.md)
