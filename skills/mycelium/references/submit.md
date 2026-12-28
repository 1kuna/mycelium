# Submit

## Run a project command

Run from the same folder you use locally. In a checkout, Mycelium finds the
project and locks at the root and runs in your subfolder. A local Python,
shell, JavaScript or TypeScript file can stand alone. A program on PATH
wins over a bare filename.

Outside Git, only named regular files and local Python imports go along
(up to 100 MiB total). Hidden files, symlinks and ignored files stay here.
Name extra data with `--input FILE`. For a missing Python module, check the
suggested distribution before retrying. Mycelium never installs a package
based on an import name alone.

```sh
myce run -- ./scripts/test-all.sh
myce run -- uv run pytest
myce run --os macos -- swift test
myce run -- uv run python local-only/try.py --scene /tmp/scene.json --out out/a.json
myce run --input local-only/frames -- python local-only/try.py
myce run -- python local-only/try.py --seed {} --out out/{}.json ::: 1 2 3
```

It waits, then prints the command's output, or a test suite's totals, on
stdout. The exit code, time and machine go to stderr. A failure adds what
failed and `myce logs JOB_ID` for the rest. Use `--wait` to stream the log
instead, or `--detach` for only the job ID. If the wait is interrupted, repeat
the command to rejoin the same job. Repeating a finished command with the same
files returns its saved result. To run it again, for example to time it, add a
new `--key`.

- **Files in Git.** Every tracked file goes with its edits, and so does every new file
  Git doesn't ignore. A file the command names goes too when Git ignores it or
  it lies outside the project. An outside file lands in the project's root and
  its argument is rewritten to match. For a file or folder that only the script
  names, add `--input PATH`, or `--input DEST=PATH` to choose its place.
  A link inside an input folder that points outside stays on the submitter and
  is listed in the receipt. A directly named link may be sent after the usual
  credential checks.
  Mycelium reads the script first. It stops if an import would be missing and
  notes other files that stay here, with the flags to add. No other ignored
  file goes. A file that looks like a credential stops the submission. If a
  match such as `token.txt` is harmless, send it with `--input DEST=PATH`. Production jobs
  take code only from commits. The job sees a fresh Git repository with one commit, so
  commands that need the project's history can't run this way yet.
- **Project.** The work is filed under the project its adapter declares, or
  else the repository the checkout was cloned from, or else its folder. A
  worktree or clone needs no flag. Loose files use the nearest adapter.
  Without a project, loose files and temporary copies use the sender's project
  or `default` and say which. Run inside the owning checkout to send its files.
  Plain commands check the project of each named input before upload.
  Saved entries and job files use their declared project for all files.
  Mycelium does not check each file's project separately for those runs.
- **Results.** Files the command writes come back to the same places here,
  after a failure too. With `--output`, name each large result you need.
  Named outputs, paths inferred from arguments or scripts and edits to submitted
  files still return, even when replaced. When other new
  files exceed 100 MiB combined, the largest stay behind until the rest fit.
  Sizes are checked once before packing. If the check fails, all the usual
  files return with a warning. Without `--output`, you get a size warning above 100 MiB and all the usual
  files come back. The usual files include ignored folders the command or its script
  names, such as `out/`. Others are listed, and `--output PATH` brings them
  back. A path outside the project works too, such as `--out /tmp/r.json`. A
  rerun replaces the result of an earlier run. A replaced file keeps its
  permissions. Your own edits stay: if you edited a file after sending it, it
  is write-protected, or two trials wrote different content under one name, the
  returned copy goes to `.mycelium/results/JOB_ID` instead.
  Files the command deletes and links it creates aren't changed here. Use `--out DIR` to collect everything in one folder. After
  `--detach`, `myce wait JOB_ID` puts the files in place, once.
- **Trials.** Each value after `:::` is one run. `{}` marks where it goes,
  otherwise it goes last. A value such as `'--seed 1 --rate 0.1'` can hold
  several arguments. The runs share one upload, can use several machines at
  once and don't stop each other.
- **Locks.** Use `myce run --lock ci/requirements.txt -- python3 test.py`
  for a lock below the checkout root. Keep companion files beside it.
  A requirements file without a Python version leaves unrelated commands alone.
  A missing explicit lock stops submission. Without `--lock`, tools like
  `uv run` can create a lockfile and send it back as a new file.
- **Tools.** A `pixi.lock` in the root, or the only one in the folder of the
  script you run, supplies its tools. If it lacks a `uv` or Node command that
  yours names, Mycelium adds it for this job. Without a lock, Mycelium supplies the tools
  the command names, itself or in the shell scripts it runs, such as ffmpeg,
  Node, Go or uv. The project's own file sets the version: `go.mod` or
  `go.work`, `.nvmrc`, `.node-version`, `.python-version`, `.tool-versions`,
  `rust-toolchain.toml`, or the range in `package.json`, `pyproject.toml` or
  `Cargo.toml`. A pinned version can come as a later release of the same
  series. Otherwise it's the version this machine uses. If no machine can have
  the version, nothing is sent. Swift is the machine's own. It doesn't search the rest
  of the source, so a tool that only a test starts must be declared.
  If a tool is missing, check the failure and `myce logs ID`.
  Some errors suggest how to declare it. `uv.lock`
  projects run through `uv run` with their development groups.
- **System.** Use `--os macos` or `--os linux` if the suite only works there.
- **Xcode.** `myce run --os macos -- xcodebuild ...` goes to a Mac with a full Xcode. If a script calls `xcodebuild`, add `--needs '{tools: [xcodebuild]}'`. Builds there are unsigned, so pass `CODE_SIGNING_ALLOWED=NO`.
- **iOS Simulator.** On a plain Mac job account with an installed runtime, use `myce run --os macos -- xcodebuild test -scheme Sample -destination 'platform=iOS Simulator,name=iPhone 17'` with a supported device name. The job creates the device. Direct `xcrun simctl` also requests full Xcode. If a script calls either tool, declare `--needs '{tools: [xcodebuild]}'` and use the names on `PATH`. Keep create, boot and test together. The device set goes away with the job.
- **Services.** Databases, containers and installed apps aren't supplied. Tests
  that need them behave as they would on a machine without them.

## Ways to submit

- **Credentials.** Commands and saved entries refuse likely credentials in source, including test fixtures. For a harmless fixture in a saved entry, exclude it from source first, then use `myce run --entry NAME --input DEST=PATH`. For unattended jobs, declare `inputs: {DEST: PATH}` in the entry or call Python’s `client.run_entry(NAME, inputs={"DEST": "PATH"})` with the same mapping. Whole Git archives respect `export-ignore` in `.gitattributes`. For selected Git paths, directories or tar snapshots, leave the fixture outside the selected files.

- **Command details** — In a checkout, run
  `myce run --output result.txt --out ../accepted -- python3 measure.py`.
  To check first, use `myce run --resolve -- python3 measure.py` with the
  same input, output and GPU requirements. This asks the queue about live
  targets without uploading the source archive, creating a job or running
  the command. The queue receives spec metadata, arguments and lock data.
  Add `--summary` for a single JSON line grouping machines with the same
  placement decision. Check `eligible`, `reason` and `resource_wait`.
  An eligible route can still be waiting for resources. With a reference,
  check `comparison` and any measured `ready_cost_seconds`. A missing cost
  is unknown. Exit 1 means no eligible route when a report is present.
  Omit `--summary` for file and tool discovery or individual trial details.
  Direct project executables are checked in the frozen archive. Linux ELF
  and macOS binaries narrow placement by OS and CPU architecture. For a
  universal Mac executable, Mycelium checks each usable slice against the
  architecture table. Include generic x86-64 or arm64 slices. A specialized
  slice such as x86_64h cannot qualify a generic worker. A matching target still needs
  compatible libraries and drivers. If a worker has no matching build,
  blocked rows name the worker OS, architecture and requested backend.
  Review `discovery.observed` for files, inputs and locks. The CLI infers
  tools, Python and Node imports, network hints and native builds from the command
  and frozen source. Python discovery follows interpreter flags such as
  `python3 -u measure.py` and checks the exported entry point for a local
  `python3 -m package.module`. Use `python3 .` or `python3 DIR` to run that
  directory's `__main__.py`. With `-m`, a package with `__init__.py` takes
  precedence over a same-named script. For `node --enable-source-maps app.mjs`,
  the CLI checks the exported script and reports package names from literal
  imports and `require` calls. For `node .` or `node DIR` it checks the
  package's `main` or default index file in the exported tree.
  The preview follows literal imports into local Python and Node helpers
  in the exported snapshot, including Python package initializers. It
  checks local Node preloads such as `--require ./setup.cjs` before
  submission. For literal Python `open` and `Path.read_text` or `read_bytes`
  calls and Node `readFile` or `readFileSync`, check
  `discovery.inferred.unstaged_reads` for possible missing files. It lists
  up to eight source locations, also shown in the summary. Check each line.
  A file may be optional or generated by the command. Use `--input DEST=PATH`
  only for data you approve. Computed paths and multiline calls can be missed.
  These hints stay local and never stage files. Discovery reads
  up to 1 MiB across scripts and Node package lookups and leaves explicit
  input contents out of that scan. `discovery.inferred.partial` flags a
  limited scan, for example when an imported script comes from `--input`
  or the remaining budget cannot cover a preload's manifest. Use the
  direct script path to skip that manifest lookup. Import names can
  include local modules. Dynamic and conditional imports may be missed.
  Use a lock to install dependencies. Inline code and unfamiliar options can
  prevent the CLI from identifying an entry file.
  Submission sends the Git archive and explicit inputs. Give each
  `--input DEST=PATH` a separate file destination, even on case-insensitive
  workers. Top-level `.myce-` names are reserved. Keep credentials
  outside that archive, lock data and argv. Use Git `export-ignore` to omit
  private files. Myce refuses common credential files and arguments, and a
  settings file such as `.npmrc` when it holds a password or token. The refusal
  names the file.
  It detects locks in the project root. Python commands,
  including `pytest` and `torchrun`, use `uv.lock` or `pixi.lock`, then
  `pylock.toml`, then `requirements.txt`. Node commands, including `npm` and
  `tsx`, use `package-lock.json` first. Shells, `make`, `just` and `env` use
  `uv.lock` or `pixi.lock`, or else the only other lock. Any other tool uses
  only `uv.lock` or `pixi.lock`. A project lock left out of a shell or other
  tool appears in `discovery.observed.unused_environment_files` and in a note
  on submission (`--id-only` and `--summary` submissions omit the note).
  To choose for one command, add `--lock requirements.txt` or `--lock none`
  before `--`, for example `myce run --lock none --wait -- bash run.sh`.
  With `none`, Myce still supplies `uv`, `uvx`, `node`, `npm` and `npx` when the
  command names them, because workers don't carry them.
  Myce asks for this when a shell command could use either a Python or an
  npm lock. Repeat it with `--resolve`, `--qualify` and any retry.
  With `requirements.txt`, `pylock.toml` or `package-lock.json`, the worker
  must also have the command's own tool unless the lock is known to install
  it: a Python or Node interpreter, an npm package's `bin` entry, or a pinned
  `pytest` or `torch` for `pytest` and `torchrun`. For another locked Python
  tool use `python3 -m TOOL`. With `pixi.lock` the worker must have a common
  tool, such as ffmpeg, that the lock doesn't install. Myce doesn't check for
  others, or for any with `uv.lock`, so list those with `--needs '{tools: [make]}'`.
  A Python lock other than Pixi needs a version from `.python-version`,
  `requires-python` or a command such as `python3.12`.
  A command such as `python3.12 measure.py` or a `#!/usr/bin/env python3.12`
  script selects that minor for a Python lock. Without a lock the worker
  needs that exact executable. Inside `uv run`, use `python` or a version
  matching the project environment. For a uv
  project that only installs dependencies, `uv run python measure.py`,
  `uv run measure.py` and `uv run -m package` use the interpreter Mycelium
  prepared from the committed uv.lock. This avoids installing twice.
  Myce checks the lock against pyproject.toml with local `uv lock --check`
  offline, including for `uv run --locked`. Keep `uv` and a compatible Python
  on PATH outside the project. Myce gives uv a temporary PATH of external
  interpreters, following virtual environment links to their base Python
  and skipping links into the checkout. It checks only the frozen pair
  and disables builds and downloads. To use the committed lock as-is,
  request `uv run --frozen`. With development groups, an editable install,
  extras or other uv options, the job runs your `uv run` command itself. Move standalone `uv.toml` settings
  into `[tool.uv]` in the committed `pyproject.toml` or use an adapter.
  Move inline script dependencies into the project lock.
  Without a lock a bare executable becomes a required worker tool. Direct scripts
  with `#!/usr/bin/env python3` or `#!/usr/bin/env node` use the same locks
  as the interpreter command. For flags use `#!/usr/bin/env -S python3 -u`.
  If a script hardcodes `/usr/bin/python3`, run `python3 script` so the
  worker can select the locked interpreter.
  For a missing `./compute`, commit one matching translation unit per backend.
  CPU takes one of `compute.c`, `compute.cc`, `compute.cpp` or `compute.go`.
  CUDA takes `compute.cu` and XPU takes `compute.sycl.cpp`. For Metal,
  `compute.metal.mm` is Objective-C++ with Metal and Foundation linked.
  Each worker builds its matching source and requires only that route’s
  compiler plus `sh` and any tools you declare. Native Linux workers
  check their service `PATH` first. They also find `nvcc` under `CUDA_HOME`,
  `CUDA_PATH` or `/usr/local/cuda`, and `icpx` under `ONEAPI_ROOT` or
  `/opt/intel/oneapi`. Only attempts requesting the compiler get its
  extra paths, and a locked environment with another SYCL version than the
  installed `icpx` only sees that compiler if the job requests it. If `tool_path_conflict` names a tool, remove the job's
  PATH override or the conflicting command in its locked environment.
  The resolve report lists a single recipe under `discovery.inferred.native_build`
  or multiple recipes under `discovery.inferred.native_builds`. A CPU source
  alone cannot satisfy a GPU request. Add the matching accelerator source
  or select CPU if the job supports it.
  Competing units for one backend require an explicit implementation in an
  adapter. A committed executable takes precedence over matching source files.
  Use `--needs` for requirements the command cannot reveal. For example,
  `myce run --resolve --needs '{platform: [cuda, xpu], cpu_cores: 4, host_memory_gb: 8, min_device_memory_gb: 16}' -- python3 measure.py`.
  Remove `--resolve` to run. List only backends
  the command supports. The same map accepts resource requirements including
  tools and sharding, plus `disk` for storage. A device memory minimum or
  a GPU selector rules out CPU even if the command supports both.
  Use `memory_gb` for a size estimate that also applies on CPU.
  Ordinary commands default to CPU. Multiple matching native implementations offer the backends supplied
  by source and allowed by your requirements. Use `--gpu cuda` to require CUDA,
  or `--needs '{platform: [cuda, xpu]}'` to allow either accelerator.
  Use an adapter for explicit source selection, custom builds or production.
  Keep outputs outside the checkout
  or ignored. Repeating the same command and inputs adopts the same job.
  For exact output checks use `myce run --reference result.txt=../expected.txt --out ../accepted -- python3 measure.py`.
  Only the reference digest and size travel. Keep the reference outside the
  exported source and inputs. Repeat the flag for each checked result.
  A mismatch fails the job and withholds the result. Use `--resolve` with
  the same reference to see each route's comparison. Add `--verified` to
  require a previous match on the current worker image for the same command,
  environment, source, inputs and references. The worker checks the required
  executables on the selected backend again before launch. A replacement
  compiler or interpreter requires a fresh comparison. If the worker cannot
  identify a tool, check its service PATH and worker version. Mycelium checks
  each new result again. Production parity requires separate approval.
  For a repeatable fixture, `myce run --qualify --reference result.txt=../expected.txt -- python3 measure.py`
  asks eligible workers to check unknown tools before uploading trial inputs.
  A missing tool excludes that route. If none qualify, check `targets[].reason`
  and retry after fixing the missing prerequisite. It runs one trial per
  eligible untested machine and target, including each compatible card for
  single-card jobs. The planner chooses a fitting group
  for sharded jobs. Use this only when repeating the command is safe.
  To get the result in one call, use
  `myce run --qualify --summary --reference result.txt=../expected.txt --out ../accepted -- python3 measure.py`.
  After the trials pass, the scheduler selects a verified route for one
  final run on the same frozen inputs. Among equally available verified
  routes, it uses estimated time including setup and saves cards on a tie.
  This shares its job key with
  `--verified --out`. A mismatch stops the run before that submission.
  To get the verified job receipt and handle the download separately, use
  `--qualify --verified` without wait or output directory flags.
  Repeat the same invocation after an interruption to adopt its jobs.
  A different compiler, interpreter or selected image gets a fresh trial.
  Rolling back after a failed replacement also gets a fresh trial if
  neither version produced a comparison. For a repair Mycelium cannot
  observe, such as restoring an external service, use a new `--key`.
  Upgrade the queue first. Older queues can ignore a device requirement
  on a mixed CPU and GPU list and lack automatic qualification support.
  For trials alone, add `--summary` for just the counts and job IDs on success.
  Failed comparisons still include the full report.
  In Python use `client.run_command(["python3", "measure.py"], mode="qualify", references={"result.txt": "../expected.txt"}, out="../accepted")`.
  Supply `needs` and `inputs` as dictionaries. Use `mode="resolve"` for
  read-only advice, `mode="verified"` to require a prior match or the
  default mode to run once. On refusal read `EntryPreparationError.reason`
  and any report in `.receipt`. For a failed trial, `failures[JOB_ID]`
  gives the target, machine, any single-card pin, reason and next step.
  Inspect `targets` for missing tools, mismatches and measured costs.
  An eligible target can have a `resource_wait`. It describes current
  contention or a missing reading. Preview reserves no resources.
  Each `ready_cost_seconds` estimates time to a result with no queue wait,
  including setup and transfer of missing inputs. A matched route can
  lack a price when the worker has no measured setup or transfer rate.
  See `reason`. After eviction, Mycelium adds the measured build time of
  each missing image once. The measurement belongs to that worker,
  fingerprint and recipe. Switching between an isolated image and a local
  installation requires a new comparison.
  A measured run belongs to the implementation and exact card or shard
  group that matched. Placement also accounts for availability, sharing
  and uncertainty. A single fast trial may still tie another route.
  A verified job can wait for a faster worker to prepare its image when
  the measured saving covers both setup and comparable queued work.
  A stalled registry or an overrun lets a ready worker take the job.
  Correct a mismatch before qualifying that implementation again.
  The command can read `MYCE_DEVICE` and `MYCE_PLATFORM` for framework
  selection. Dynamic dependencies need an explicit declaration.

- **Adapter entry** (the default for project work). From the project root
  use `myce run --wait` for the default or sole entry, or
  `myce run --wait --entry NAME`.
  Add `--out DIR` to wait and fetch declared outputs. To pass arguments to the
  entry, use `myce run --wait --entry NAME -- ARGS`.
- **One-off:** outside a checkout, `myce run --wait -- CMD` runs an installed command; `--out DIR
  --output NAME` returns its files. Use `--output NAME` by itself to keep a file
  for `myce result` later. `--gpu cuda|xpu|metal` asks for an accelerator.
- **Job file:** `myce submit FILE`, or Python `client.submit(spec)`, for specs
  you build in code, including exact specs with `extension` and `extension_digest`.

For batch YAML with local `inputs: {DEST: relative/path}`, use
`myce spec check --resolve --files-from DIR job.yaml`, then
`myce submit --files-from DIR job.yaml`. Omit `--files-from` for
already uploaded `files` references.

`myce run --id-only` prints the accepted ID for either an entry or an inline
command and suppresses the inherited completion receiver for new jobs.
Save the IDs and wait once with `myce wait ID1 ID2 ...`. Add `--out DIR` to
fetch each succeeded job’s verified outputs in the same call.

For a completion wake, pass `--notify TARGET` (or set `MYCE_NOTIFY`) to
`myce run` or `myce submit`. For an inline command, use `--project PROJECT`
for the receiver's project. Python's `submit`, `submit_yaml`,
`submit_and_wait`, `run` and `run_entry` take `notify="TARGET"`; use `submit`
or `run_entry(..., wait=False)` to hand back with the job ID.
[Completion wakes](../t3-binding.md)

Put requirements, class, command and files at the top level of an entry or
spec, and opt-ins under [`advanced`](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#advanced-settings).

For CI on merges to main, commit an entry with the suite command and use the
[shared CI listener](https://github.com/1kuna/mycelium/blob/main/docs/development.md#reuse-the-ci-listener).

## Source and keys

An entry sends the files on disk, as a [project command](#run-a-project-command)
does. `source: {git: HEAD, paths: [scripts/]}` sends selected
paths. A production entry needs those files committed; `source: {directory: DIR}` sends a folder. The adapter itself is
frozen separately, so uncommitted edits to it are fine.

The default key comes from the entry, source and arguments, so the same run
twice is one job. Pass `--key NAME` for an intentional repeat. When the local
receipt shows `submission_unconfirmed` or an `input_import_failure`, rerun the original command
with the same key and intent, including any `--supersedes` value saved as
`spec.supersedes` in the local receipt. Uploads resume where they stopped.
After the queue accepts an entry, Mycelium removes its staged files and keeps
the local receipt with the source digest. Later commands clean up interrupted
removals. To avoid rewriting unchanged files, Mycelium also keeps one
copy-on-write source snapshot in the shared Git directory under `myce-source/`
when the filesystem supports it. Linked worktrees share the latest snapshot.
You can remove it between submissions. Pending uploads have independent copies.

The submit reply and `myce run --entry` JSON output include [`portability`](waiting.md#holds)
when a variant or placement change could widen coverage. `myce run` and
`myce submit` print a one-line summary on stderr.

Submission checks the spec, extension, lock and companion, placement,
checkpoint policy, stored and shared inputs and `after:` mappings, and
refuses with `job_spec_invalid` listing every problem. Fix all of them before
submitting again.

Replaying the key of a failed job returns that same failed job. To run it
again, rerun the entry with the fix and pass `--key NEW --supersedes
FAILED_JOB_ID`, using the failed job's ID even if it had superseded an earlier
one. `--supersedes` only moves completion notification to the replacement.
Save the new key.

Memory is learned per frozen recipe: command, arguments, working directory,
environment, lock or extension, sidecars and input identities. Size
declarations, keys and job IDs aren't part of it. A revised recipe starts
from its declaration again; a clean run of a recipe clears an earlier memory
raise for it. A preempted or cancelled attempt that used more than its charge
raises the next one. One that used less changes nothing, because it might still
have grown.

## Environments

Without an environment the command uses the worker's installed tools; list
them in `needs.tools` so placement skips machines without them. Mycelium supplies
`uv`, `uvx`, `node`, `npm` and `npx` when an entry names them. For exact
versions, use a lock. `myce init` picks up `pixi.lock` or `uv.lock`. Name any
other lock with `--lock`, such as `myce init --lock requirements.txt -- COMMAND`.

Entries resolve `lock_file` from the project root (the folder holding
`.mycelium/`). For `myce submit` or Python `client.submit(Path("job.yaml"))`,
place it beside the job file or in a
subdirectory, even when `--files-from` points elsewhere. Mycelium freezes
the lock and its companions (`pixi.toml`, `pyproject.toml` or `package.json`)
into the job, so later edits need a new run. Each file is limited to 1 MiB.

```sh
# env/pixi.toml and env/pixi.lock come from `pixi lock` in your project.
cat > .mycelium/adapter.yaml <<'YAML'
project: example
entries:
  pixi-task:
    source: {directory: source}
    run:
      command: [sh, -c, "printf 'pixi-ok\n' > result.txt"]
    environment: {backend: pixi, lock_file: env/pixi.lock}
    outputs: {result.txt: results}
YAML
myce run --entry pixi-task
```

Workers run `pixi install --frozen` with Pixi 0.81.0 and use the submitted
lock as written. After editing the manifest, run `pixi lock` and commit the
updated files. Use a lock format the worker supports.
npm projects use `environment: {backend: npm, lock_file: package-lock.json}`.

An npm recipe freezes `package-lock.json` and the adjacent `package.json`. If both `pixi.toml` and `pixi.lock` are present beside them, Mycelium installs the default Pixi environment first and uses its tools before the worker’s tools. Without that Pixi layer, only machines with `node` and `npm` on their worker’s `PATH` can take the job. The default environment’s locked platforms determine eligible operating systems and architectures when the lock declares them. It runs `npm ci` from the frozen recipe and links the package tree as `node_modules` in the package directory inside the attempt’s staged work tree. A different `run.workdir` inside that tree also gets the link for commands that use `./node_modules`. For a lock from outside the staged tree, the worker links the packages at the in-tree workdir or work root. Existing `node_modules` entries take precedence. Node’s ESM imports and CommonJS `require` resolve packages through normal directory lookup, and package executables are on `PATH`.

Linux workers with bubblewrap, OverlayFS and per-job memory accounting give eligible jobs outside the production and deadline classes a writable view of `node_modules`. Writes and copies of modified files count toward the job’s memory use and disappear at exit. If the worker cannot mount the view, the package tree stays read-only and the JSON environment status gives the reason.

Mycelium doesn't run container images. Lock the image's Python stack instead,
declare weights as `model_snapshots`, and run a server as a native sidecar
([GPU recipes](gpu.md#one-card-batch-through-a-resident-model)).

### Prebuilt Python wheels

Use `uv.lock` with `pyproject.toml` or a frozen `requirements.txt`. Pin Git
dependencies to full commits and use a SHA-256 pin on each archive. In
`requirements.txt`, use an explicit archive URL for a source distribution.
Workers with `no-retained-data` build each recipe inside the attempt.
The reuse rules below apply to workers that retain data.

Check `myce spec check --resolve --files-from . job.yaml` before a long
private install. Its notes flag requirements that force a fresh install
on every attempt. A matching lock in another job's cache only saves
setup time if the worker can share it under this job's data policy.

Workers with isolated build support prepare frozen recipes before a grant.
Source builds and private packages reuse images within the project. Public
wheel recipes use shared images.

For ephemeral jobs, exact default-registry pins like `packaging==25.0` in
`requirements.txt` can also reuse a verified wheel image. Each attempt
refreshes missing hashes after grant and reuses the image when the selected
wheel digests match. Supply SHA-256 pins for pre-grant
preparation on workers with isolated build support.

Upload each private wheel once using the same project name as the job.

```sh
myce file put --project example --wheel dist/example_pkg-1.0-py3-none-any.whl
```

The command prints `sha256` and `size_bytes`. Use a `pylock.toml` with a
SHA-256 pin for every wheel, including public dependencies. Start with
`uv export --frozen --no-dev --no-emit-project --format pylock.toml -o pylock.toml`.
Keep compatible wheel entries and their markers, and remove source
alternatives. For each private package, replace its source and index with a wheel
`archive` like the one below. Use the uploaded wheel's filename and byte count
in the URL and its digest in `hashes.sha256`.

```toml
lock-version = "1.0"
created-by = "uv"

[[packages]]
name = "example-pkg"
version = "1.0"
archive = {url = "https://myce.invalid/wheels/1234/example_pkg-1.0-py3-none-any.whl", hashes = {sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}}
```

Use `environment: {lock_file: pylock.toml, python: '3.12'}` in the entry,
then submit with `myce run --entry NAME`. The worker resolves the upload
through the queue and installs only verified wheels. It reuses the image
within the supplying project. An image built entirely from public wheels
can be shared. Use `advanced: {worker_data: ephemeral}` to request an
[attempt deletion receipt](execution.md#ephemeral-worker-data).

## Sizes

Leave sizes out unless you know the real peak; Mycelium measures every run.
A command with no `needs` runs on CPU. `cpu_cores` sets the thread count the
job gets (`MYCE_CPUS`, `OMP_NUM_THREADS` and similar). Leave it out and an
experiment gets one thread plus a share of the cores its machine has spare when
it starts, so read `MYCE_CPUS` instead of the machine's core count. Production
and `--reference` runs get no extra threads, because a thread count can change
the last digits of a result. GPU and memory declarations are covered in [GPU work](gpu.md).

Set a hard minimum only when the job cannot run below it, with the reason:

```yaml
needs:
  min_host_memory_gb: 80
advanced:
  requirement_reasons:
    min_host_memory_gb: "The in-memory index needs 80 GiB before serving its first request."
```

`advanced.memory_limit_gb` is a hard cap. On older Linux kernels or for
cgroups adopted from an older worker, a host kill after an earlier allocation
failure can be reported as `memory_killed`. A job that runs out of disk is
stopped at the host's free-space floor and retried where there is room.

## Isolation

Plain commands default to credential protection. Pass any access a job
needs as a declared input. Use `advanced: {isolation: ci}` for builds and tests
that need a private `HOME`, with network access off unless
`needs.network: true`. On configured macOS workers, plain commands run
under a separate standard account and can apply their own `sandbox-exec`
profile. Sandboxed commands, extensions and Macs without a provisioned
account pool use Seatbelt, which rejects a second profile. See
[native isolation](https://github.com/1kuna/mycelium/blob/main/docs/native-isolation.md).

Windows native workers accept plain CPU commands with the default isolation.
Use a machine-wide toolchain and an explicit `cmd.exe /d /c` for batch
entry points such as `npm.cmd`. Select the Linux CUDA target for work that
runs in the personal app's WSL2 distro. Both targets share one host resource
ledger. See [Windows isolation](https://github.com/1kuna/mycelium/blob/main/docs/native-isolation.md#platform-details).

## Models

Declare the snapshot (`repo` and a full 40-character `revision`, optionally
`files`) under `model_snapshots`. The worker fetches and verifies it into
`$MYCE_MODEL_NAME`. Private staging downloads fresh copies on every attempt.
If you know the total input footprint, `disk.input_bytes` includes the
snapshots, uploaded files and their writable copies. When the missing
portion cannot be sized or estimated from prior transfers, setup time
stays unknown. The job can still start on available capacity.

Gated or private repositories need the hub token as the worker's local
secret `hf_token`. Never put a token in a job or pre-download its snapshot.

## Inputs

`inputs: {DEST: local/path}` and `--input DEST=PATH` upload files from the
project root, frozen and verified with the job. For large reusable data, put
an immutable copy on the NAS and declare `shared_inputs.NAME` with `nas`
(relative to the checkpoint root), `sha256` and `size_bytes`; the worker
verifies it, stages it locally and sets `$MYCE_INPUT_NAME`. Archives add
`archive: tar.gz` and `unpacked_bytes`. If staging reports insufficient
space, shrink the input or ask the host operator to free disk.

## Pieces and stages

Use `fan_out.pieces` in a `myce submit` job file and `pieces` on a
`myce run` adapter entry. Wait once with `myce wait --out DIR PARENT`.
The queue stores up to 256 pieces per family. Use unique lowercase keys.
Keep the executable and environment in the base entry. For example, run
`python score.py` with `args: [--slot, a]` on one piece and
`args: [--slot, b]` on another. Each piece's arguments follow the base
command. Adapter entries also allow per-piece `inputs`.

Group pieces with comparable runtimes. Mycelium uses accepted runs to
estimate later pieces on the same machine or a compatible platform. A new
base command or source archive starts a separate timing history. Memory
learning also tracks each piece's exact arguments and frozen inputs.

Use `max_concurrency` to limit how many pieces run at once.
Pieces run in parallel across every machine that fits, and a failed piece
doesn't stop the others. `after:` starts a stage when its parent's outputs are
accepted and receives them by digest. A failed producer fails waiting
consumers. A cancelled producer cancels them. Submit known stages together so workers can cache
outputs for waiting stages. Leave placement open to let the queue weigh
transfer savings against waiting for the producer’s machine. See
[pieces](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#plain-command-pieces).

After comparing outputs on a new machine kind (OS, architecture, platform),
[record its production approval](portability.md#registered-extensions-and-production).

## Several jobs, recovery and shared model loads

- **One job.** Use `myce run --summary --out DIR --entry NAME` for one outcome with verified outputs. Omit `--out` when you only need the exit code. Use `--wait` in place of `--summary` when you need live logs. For inline files, add `--output NAME` for each file. `--wait`, `--summary` and `--out` clear inherited `MYCE_NOTIFY`.
- **Several accepted jobs.** Submit with `myce run --id-only --entry NAME` or `myce run --id-only --key KEY -- COMMAND ARGS`. Check each exit and save each printed ID. Run one `myce wait --out DIR ID1 ID2 ...` in your local background command runner and request one report on exit. It waits through ordinary queue changes and reconnects, fetches verified outputs for succeeded jobs, and gives the next action for failures. It returns early for a hold you need to fix, or when only stalled jobs remain. If you lost the wait or the IDs, run `myce status --project PROJECT --since 24h` once for the counts and what failed or stalled. [Batch waits and optional webhooks](../t3-binding.md)
- **Add a completion wake.** For an accepted job without a receiver, run `myce notify attach JOB_ID TARGET` using a registered name in its project. Repeating it returns the same delivery ID. [Completion wakes](../t3-binding.md)
- **Fetch separately if needed.** Run `myce result JOB_ID --out DIR` within 72 hours by default. Mycelium checks each file's size and SHA-256. Check the content for the task. [Results and retention](results.md)
- **Recover an interrupted submission.** Keep the job ID and key. Repeat the same command with the same key and receiver if the reply was lost. Entries derive a key from the work and adopt the same job on repeat. For a deliberate rerun of identical work use a new `--key`. [Submission identity](#source-and-keys)
- **Many items with a shared model load.** Upload immutable model and item files, then use `myce submit PIPELINE.yaml` with mailbox-aware stage commands. Use `myce wait --out DIR ID` once for the batch. Keep waiting on that ID if maintenance drains a resident between batches. On failure, read the grouped task/stage causes and inspect the indicated resident logs. Find individual IDs for results or cancellation in `pipeline_tasks` under `myce status ID --json`. [Pipeline YAML and resident protocol](https://github.com/1kuna/mycelium/blob/main/docs/v7/pipelines.md)
