# Submit

## Run a project command

Put `myce run --` in front of the command, in the folder you'd run it from
here. In a checkout, Mycelium sends the project and runs in your subfolder.

```sh
myce run -- ./scripts/test-all.sh
myce run -- uv run pytest
myce run --input local-only/frames -- python local-only/try.py
myce run -- python local-only/try.py --seed {} --out out/{}.json ::: 1 2 3
```

It waits, then prints the command's output, or a test suite's totals, on
stdout. The verdict goes to stderr. Use `--wait` for streaming logs,
`myce logs JOB_ID > run.log` to save retained logs, or `--detach` for only
the job ID. If interrupted, use the printed resume command. Repeating a
finished command with the same files returns its saved result. Add a new
`--key` to run it again.

- **Files that go.** Every tracked file goes with its edits, and so does every
  new file Git doesn't ignore. So does a file the command names, even if Git
  ignores it or it lies outside the project. An outside file lands in the
  project's root and its argument is rewritten to match. For a file or folder
  that only the script names, add `--input PATH`, or `--input DEST=PATH` to
  choose its place. Mycelium stops if an import would be missing and notes
  other files that stay here. Production jobs take code only from commits.
  With `tracked_only: true` in the project adapter, use `git add FILE` to include a new file in the source snapshot.
- **Git history doesn't go.** The job sees a fresh repository with one commit.
- **Outside Git**, only named regular files and local Python imports go.
  Hidden files and symlinks stay here.
- **Credentials** stop the submission, even in a test fixture. For a harmless
  match such as `token.txt`, use `--input DEST=PATH`. A saved entry must also
  leave the file out of its source: add it to `.gitattributes` with
  `export-ignore`, then name it under the entry's `inputs`.
- **Project.** The work is filed under the project its adapter declares, or
  else the repository the checkout was cloned from, or else its folder. A
  worktree or clone needs no flag. Without a project, loose files and temporary
  copies use the sender's project or `default` and say which. Plain commands
  check which project each named file belongs to. Saved entries and job files
  don't.
- **Tests picked from Git history.** The job has no `origin/main` either. Run the
  selector here, then send the tests it names.
- **Results.** Files the command writes come back to the same places here,
  after a failure too. That covers ignored folders the command or its script
  names, such as `out/`. Others are listed, and `--output PATH` brings them
  back. With `--output`, name each large result you need, because other new
  files then share 100 MiB and the largest stay behind. A rerun replaces an
  earlier run's result. Your own edits stay: if you changed the file after
  sending it, the returned copy goes to `.mycelium/results/JOB_ID`. Files the
  command deletes, and links it creates, aren't changed here. Use `--out DIR`
  to wait and collect them in one folder. [Results](results.md)
- **Trials.** Each value after `:::` is one run. `{}` marks where it goes,
  otherwise it goes last. A value such as `'--seed 1 --rate 0.1'` can hold
  several arguments. The runs share one upload, can use several machines at
  once and don't stop each other.
- **Locks.** Mycelium finds the lock in the project root. Python commands use
  `uv.lock` or `pixi.lock`, then `pylock.toml`, then `requirements.txt`.
  Use `--lock` for a named requirements file such as `requirements-dev.txt`.
  A Python lock without a project version uses 3.12.
  Mycelium installs only the packages a lock lists, so a `requirements.txt`
  needs its indirect dependencies too.
  Node commands use `package-lock.json` first. For another file, or when Mycelium
  asks which one, put `--lock ci/requirements.txt` before `--`. `--lock none`
  uses the worker's own tools, for a command that needs none of the project's
  packages. Without `--lock`, tools like `uv run` can create a lockfile and send
  it back as a new file.
- <a name="tools"></a>**Tools.** A `pixi.lock` in the root, or the only one under the script's folder,
  supplies its tools. For ordinary commands without a script path, Mycelium
  skips unrelated nested locks. Use `--lock path/to/pixi.lock` to select one.
  Otherwise Mycelium supplies the tools the command names,
  itself or in the shell scripts it runs, such as ffmpeg, Node, Go or uv.
  Ask Mycelium to supply tools an unlocked portable command doesn't show with
  `--needs '{tools: [rg, zstd]}'`. A second `--needs` replaces the first.
  To require the worker's own copy, use `--lock none` with `--needs`.
  Placement requires the worker to have any declared tool the job's environment
  doesn't supply, such as `make` or `xcodebuild`. The
  project's own file sets the version, such as `go.mod`, `.nvmrc`,
  `.python-version`, `.tool-versions` or `rust-toolchain.toml`. Without one,
  it's the version this machine uses, or a conda-forge version if you declared
  the tool and it isn't installed here.
- **Python with uv.** `uv run` works as it does here, development groups
  included. When a project only installs dependencies, Mycelium prepares them
  from `uv.lock` and first checks it with the `uv` on your `PATH`.
  `uv run --frozen` skips that check.
- **Settings** go first: `myce run -- PYTHONPATH=src pytest`.
- **OS coverage.** If other systems would fail or skip tests, use `--os 'linux: tests file locking'`.
- **Xcode.** `myce run -- xcodebuild ...` goes to a Mac with a full
  Xcode. If a script calls `xcodebuild` or `xcrun simctl`, add
  `--needs '{tools: [xcodebuild]}'`. Builds are unsigned, so pass
  `CODE_SIGNING_ALLOWED=NO`. A build and its simulator tests can run in the
  same job. Keep creating, booting and testing a simulator in one job,
  because its devices go away with it.
  [Simulator tests](https://github.com/1kuna/mycelium/blob/main/docs/adapter.md#ios-simulator-tests)
- **Metal shaders.** For a project that compiles shaders, use
  `--needs '{tools: [xcodebuild, metal]}'` so Mycelium can check for the
  compiler before starting the build. `myce run -- xcrun metal ...`
  checks for it automatically. On Xcode 26 and later the Mac needs Apple's
  separate component, installed with `xcodebuild -downloadComponent MetalToolchain`.
  Jobs that select another Xcode with `DEVELOPER_DIR` manage their own Metal toolchain.
  The `metal` requirement checks the worker's default Xcode.
- **Services.** Databases, containers and installed apps aren't supplied.

## Ways to submit

| You have | Use |
| --- | --- |
| A command | `myce run -- COMMAND` |
| A saved entry in `.mycelium/adapter.yaml` | `myce run --summary --out DIR --entry NAME`. Arguments for it go after `--` |
| Several commands or entries at once | `--id-only` on each, then one `myce wait ID1 ID2 ...` |
| A job file | `myce submit FILE`, after `myce spec check --resolve FILE`. Add `--files-from DIR` to both if it has local `inputs` |
| Python code | `client.run_command([...])`, `run_entry(NAME)` or `submit(spec)`. [Python client](https://github.com/1kuna/mycelium/blob/main/clients/python/README.md#run-a-portable-command) |

A plain command's files come back by themselves. For declared files still on
the queue, the wait prints how to fetch them.
[Wait for several jobs](waiting.md#wait), or [be woken](../t3-binding.md)

Put requirements, class, command and files at the top level of an entry or
spec, and opt-ins under [`advanced`](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#advanced-settings).

### Requirements and checks

- **To see why a job is waiting:** `myce run --resolve -- COMMAND` shows which machines could
  run it and why others can't, without uploading or starting anything. Repeat
  the same `--input`, `--needs`, `--gpu` and `--lock`. `--summary` groups
  machines with the same answer. `resource_wait` means the machine fits but is
  busy now. Exit 1 means no machine fits.
- **Requirements the command can't show** go in `--needs`, for example
  `--needs '{platform: [cuda, xpu], cpu_cores: 4, host_memory_gb: 8, min_device_memory_gb: 16}'`.
  List only the backends the command supports. The default is CPU. A program
  that can use either reads `MYCE_DEVICE` and `MYCE_PLATFORM`.
- **Exact results.** `--reference result.txt=../expected.txt` fails the job if
  the file differs. Keep the reference outside the project. `--verified` allows
  only machines that already matched it. `--qualify` repeats the command on
  each kind of machine that hasn't been compared, so use it only when repeating
  is safe. [Example](portability.md#before-you-submit)
- **Native programs.** Mycelium can build one source file per backend, such as
  `compute.c`, `compute.cu` or `compute.sycl.cpp` for `./compute`. A built
  program in the project goes only to machines it fits.
  [Native builds](portability.md#before-you-submit)

## Source and keys

An entry sends the files on disk, as a [project command](#run-a-project-command)
does. `source: {git: HEAD, paths: [scripts/]}` sends selected paths, and
`source: {directory: DIR}` sends a folder. A production entry needs its files
committed.

The default key comes from the entry, source and arguments, so the same run
twice is one job. Pass `--key NAME` for an intentional repeat. If a submission
was interrupted, or its receipt shows `submission_unconfirmed`, rerun the same
command with the same key. Uploads resume where they stopped.

A bad job is refused with `job_spec_invalid`, which lists every problem. Fix
all of them before submitting again.

Repeating the key of a failed job returns that same failed job. To run it
again, rerun it with the fix and
`--key NEW --supersedes FAILED_JOB_ID`. `--supersedes` only moves the
completion notification to the replacement.

## Environments

Without an environment an entry uses the worker's installed tools. List them in
`needs.tools` so it goes only to machines that have them. Mycelium supplies
`uv`, `uvx`, `node`, `npm` and `npx` when an entry names them. For exact
versions, use a lock. `myce init` picks up `pixi.lock` or `uv.lock`. Name any
other lock with `--lock`, such as `myce init --lock requirements.txt -- COMMAND`.

An entry finds `lock_file` from the project root, the folder holding
`.mycelium/`. A job file finds it from its own folder, even with `--files-from`.
Mycelium freezes the lock and its companion (`pixi.toml`, `pyproject.toml` or
`package.json`) into the job, so later edits need a new run.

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

After editing `pixi.toml`, run `pixi lock`.

npm links workspace members to this run's files. Entries start at the root
unless `run.workdir` is set. Both `lock_file` and `outputs` are root-relative.
Some jobs can't write to `node_modules`.

```yaml
entries:
  label:
    run: {command: [node, src/label.js], workdir: web}
    environment: {backend: npm, lock_file: web/package-lock.json}
    outputs: {web/label.json: results}
```

[Every kind of lock](https://github.com/1kuna/mycelium/blob/main/docs/environments.md#project-lock-files)

Mycelium doesn't run container images. Lock the software instead, and run a
server as a [native sidecar](gpu.md#one-card-batch-through-a-resident-model).

### Prebuilt Python wheels

A private install is quickest when the lock fixes every file it installs. Use
`uv.lock`, or exact versions with SHA-256 hashes, full Git commits and hashed
archives. `myce spec check --resolve --files-from . job.yaml` names anything
that forces a fresh install every time.

Upload each private wheel once, under the job's project name.

```sh
myce file put --project example --wheel dist/example_pkg-1.0-py3-none-any.whl
```

The command prints `sha256` and `size_bytes`. Use a `pylock.toml` with a
SHA-256 pin for every wheel, including public dependencies:

1. List the public packages in a `pyproject.toml` and run `uv lock`, if the
   project has no `uv.lock` yet.
2. Run `uv export --frozen --no-dev --no-emit-project --format pylock.toml -o pylock.toml`.
3. Delete every `sdist` line. Keep the wheels and their markers.
4. Add an entry like `example-pkg` below for each private package, or replace
   the one it has. Put the uploaded wheel's byte count and filename in the URL,
   and its digest in `hashes`.

```toml
lock-version = "1.0"
created-by = "uv"
requires-python = ">=3.12"

[[packages]]
name = "packaging"
version = "25.0"
index = "https://pypi.org/simple"
wheels = [{url = "https://files.pythonhosted.org/packages/20/12/38679034af332785aac8774540895e234f4d07f7545804097de4b666afd8/packaging-25.0-py3-none-any.whl", hashes = {sha256 = "29572ef2b1f17581046b3a2227d5c611fb25ec70ca1ba8554b24b0e69331a484"}}]

[[packages]]
name = "example-pkg"
version = "1.0"
archive = {url = "https://myce.invalid/wheels/1234/example_pkg-1.0-py3-none-any.whl", hashes = {sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}}
```

Use `environment: {lock_file: pylock.toml, python: '3.12'}` in the entry.
[How wheels are reused](https://github.com/1kuna/mycelium/blob/main/docs/environments.md#reuse-prebuilt-python-wheels)

## Sizes

Leave sizes out unless you know the real peak. Mycelium measures every run and
remembers it for the same command, arguments, environment and inputs.
`cpu_cores` sets how many threads the job is told to use. Without it, an
experiment gets one plus a share of what its machine has spare, so read
`MYCE_CPUS` instead of the machine's core count. Production and `--reference`
runs get no extra threads, because a thread count can change the last digits of
a result. [GPU and memory sizes](gpu.md#sizes-to-declare)

Set a hard minimum only when the job cannot run below it, with the reason:

```yaml
needs:
  min_host_memory_gb: 80
advanced:
  requirement_reasons:
    min_host_memory_gb: "The in-memory index needs 80 GiB before serving its first request."
```

`advanced.memory_limit_gb` is a hard cap.

## Isolation

Plain commands can reach the network but not the worker's credentials. Pass any
access a job needs as a declared input. Use `advanced: {isolation: ci}` for
builds and tests that need a private `HOME`. Its network is off unless
`needs.network: true`. If a command runs `sandbox-exec` itself, leave it plain:
macOS refuses a second sandbox. On Windows, start batch files such as `npm.cmd`
with `cmd.exe /d /c`.
[What a job can reach](https://github.com/1kuna/mycelium/blob/main/docs/native-isolation.md)

## Models and large inputs

`inputs: {DEST: local/path}` in an entry, or `--input DEST=PATH`, uploads files
with the job.

Name a model under `model_snapshots` with its `repo` and full 40-character
`revision`, optionally `files`. The worker fetches it. For a
model you name `llm`, the job reads `$MYCE_MODEL_LLM`. Private ones need the worker's own `hf_token` secret. Never
put a token in a job.

For large data you reuse, keep one copy on the NAS and name it under
`shared_inputs`. For one named `corpus`, the job
reads `$MYCE_INPUT_CORPUS`.
[Both, with examples](https://github.com/1kuna/mycelium/blob/main/docs/files.md#inputs)

## Pieces and stages

Pieces run one command on many inputs, on every machine that fits. A failed
piece doesn't stop the others. Put `pieces` on an adapter entry, or
`fan_out.pieces` in a job file: up to 256, with unique lowercase keys and
similar run times. `max_concurrency` limits how many run at once. Wait once
with `myce wait --out DIR PARENT`.

`after:` starts a stage when its parent's outputs are accepted and hands them
over. Submit known stages together. If a parent fails or is cancelled, so are
the stages waiting on it.
[Pieces and stages](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#plain-command-pieces)

To put many items through one loaded model, use a
[pipeline](https://github.com/1kuna/mycelium/blob/main/docs/v7/pipelines.md).

## Less common

- [Runnable examples](quickstart.md), including commands outside Git
- [Go build reuse and full paths in stack traces](go-cache.md)
- `myce quiet 20m` slows uploads that get in the way here, and `myce quiet off`
  ends it. Keep submitting.
- `myce watch` shows the computers at work.

## GitHub test results

Use `--github-status SUITE` on attached runs, or declare `github_status: SUITE` on an entry in the checkout’s `.mycelium/adapter.yaml` to report its unmodified runs. Add the field only after updating the Mycelium clients that read the adapter. Mycelium uses local `gh` to report completed results for clean snapshots of the exact head of an open PR from the same repository. Keep these statuses advisory.
