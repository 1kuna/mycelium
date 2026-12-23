# Software environments

A job runs a plain command with a prepared environment first on `PATH`. There
are no containers and no automatic fallback between platforms: a required
platform is strict, a preferred one permits others the environment has a
recipe for. Workers build each environment once per content hash and reuse it.

## Project lock files

Most jobs carry their own lock:

```yaml
environment: {lock_file: uv.lock, python: '3.12'}                 # uv (with pyproject.toml)
environment: {lock_file: requirements.txt, python: '3.12'}        # pinned pip requirements
environment: {lock_file: pylock.toml, python: '3.12'}              # verified wheels
environment: {backend: pixi, lock_file: pixi.lock}                # Pixi (with pixi.toml)
environment: {backend: npm, lock_file: package-lock.json}         # npm (with package.json)
```

Use one of these filenames. Entries resolve `lock_file` from the project
root. For `myce spec check --resolve` and `myce submit`, jobs and pipeline
stages resolve it from the directory containing the job file. Keep the lock
and its companions inside that directory. `--files-from` sets the base for
`inputs` only. The queue freezes the submitted bytes into the job.
Each file is limited to 1 MiB. Optional
`platforms: [cpu, cuda]` limits which platforms the environment serves.

- **uv and requirements:** the builder installs a uv-managed CPython of the
  requested version (so `Python.h` is present for Triton and similar), then the
  locked dependencies. Use an exact commit for Git dependencies and a SHA-256
  pin for a source archive. Local path dependencies are refused because the
  builder uses the frozen lock and its companion instead of the job's files.
- **Pixi:** workers run `pixi install --locked` with Pixi 0.81.0 and never
  solve. A stale lock, or one from an older Pixi, is refused at submission with
  `job_environment_invalid`; run `pixi lock` with 0.81.0 or later.

An npm recipe freezes `package-lock.json` and the adjacent `package.json`. If both `pixi.toml` and `pixi.lock` are present beside them, Mycelium installs the default Pixi environment first and uses its tools before the worker’s tools. The default environment’s locked platforms determine eligible operating systems and architectures when the lock declares them. It runs `npm ci` from the frozen recipe and links the read-only package tree as `node_modules` in the package directory inside the attempt’s staged work tree. A different `run.workdir` inside that tree also gets the link for commands that use `./node_modules`. For a lock from outside the staged tree, the worker links the packages at the in-tree workdir or work root. Existing `node_modules` entries take precedence. Node’s ESM imports and CommonJS `require` resolve packages through normal directory lookup, and package executables are on `PATH`. Keep runtime writes in the attempt’s writable directories.

Submission checks the npm manifest, lock structure and optional Pixi file
pair together. A proven recipe fault ends the job
with the available findings and one completion. An unclassified environment
build failure prefers another eligible machine within the infrastructure retry
budget. A read-only npm cache uses Seatbelt or filesystem ACLs on macOS and
bubblewrap on eligible Linux workers.

`myce status JOB --json` shows the frozen lock's digests as `environment_lock`.
Without an environment, the command uses the worker's installed tools; list
them in `needs.tools`.

## Reuse prebuilt Python wheels

[Upload and lock private wheels](../skills/mycelium/references/submit.md#prebuilt-python-wheels)
under the submitting project. Workers verify every selected artifact against
the SHA-256 pin before installing without build code or attempt files. The
worker publishes the completed image and uses copy-on-write views for
attempts. The queue keys images with uploaded wheels by project and recipe.
Public-only wheel plans use shared image keys.

Project wheel uploads are durable queue package assets and use the queue
volume's disk floor. Worker images follow the regular cache eviction policy.
Project scope is based on the submitting project name and the existing
fleet credential, which grants access to the queue. See
[native isolation](native-isolation.md) for the host trust boundary.

## Reuse Python builds from source

One builder installs every Python lock. A worker advertising
`isolated_environment_builds: ready` builds a sandboxed image before work is
granted. A worker without that support runs the same install inside each
attempt and shares nothing. Pin registry
requirements to exact versions. A range or a branch means whatever it resolves to at the
time, so each attempt installs it. A pin or a wheel URL needs a SHA-256 hash
unless it comes from PyPI or PyTorch, and so does every package once
`requirements.txt` names another index. Use a full commit for Git or an
explicit URL and SHA-256 for a source archive in `requirements.txt`.
Without hashes, the first build decides which files an exact version
means. Later attempts and other machines reuse that image without asking
the registry, until every copy is evicted. Add hashes when a release's
files could change under the same version. Hash-pinned public wheel images
are shared between projects. Unhashed pins, private packages and source builds use a
project and recipe identity. Jobs use attempt-owned
copy-on-write views. The same rule applies to named Python locks used by
an extension's main command or sidecars. Cache trim protects ordinary recipes
and isolated images for each extension's most recently registered version,
versions referenced by queued or running work, and versions that ran in a
production attempt within the last seven days.

The build can use system tools, read-only build tools, the network and a
private writable volume. The worker sizes it from the same recipe's last
measurement when available. Otherwise it uses 512 MiB for Python, tools
and filesystem overhead plus three times the source archive sizes and
the sizes of wheels that could run on the worker's OS and architecture
when that worker advertises support for the smaller estimate. Other
workers count every wheel. The estimate includes wheels with unfamiliar
platform tags. The factor covers downloading, unpacking and building.
When `uv.lock` supplies no usable sizes, staging starts with 1 GiB.
Admission reserves room above the disk floor for the build volume and a
verified copy of the same size. Only the host's room above its floor, or
its storage reservation, bounds them. The build also compiles the image's Python
files, so jobs don't compile their imports at every start. If the compiled
files don't fit in the reserved copy, the image is published without them
and the next build reserves more.
The worker holds that room until the build and its staging cleanup finish,
so competing admissions share the same disk budget.
Status gives the required and available bytes when the build is waiting for
disk. When a build outgrows its reservation, it reports `build_disk_limit`
and retries when the worker can increase the reservation. A complete
image that is too large to publish gives the next build an exact copy
requirement. If the installer fills the volume before finishing, the
worker normally grows the staging budget fourfold. For a target-specific
build it tries the all-platform estimate first if smaller, and allows
both copies to fit within the room observed at admission. If the full
volume already used that allowance, the worker waits for more space.
Each retry reserves both copies again. Older workers keep the last
learned size or use the all-platform estimate for a cold build. Growth never
counts against the build retry budget. When the host cannot hold the
larger build, it waits for disk like any other write and status says the
worker needs more disk space.
Linux uses bubblewrap and an ext4 backing
file mounted with `fuse2fs`. The worker needs `mke2fs`, `fusermount3` and
access to `/dev/fuse`. A missing tool such as `fuse2fs` appears by name in
worker inventory and `myce status`. Install it on the worker's `PATH` and
restart the worker to rerun the capability probe. macOS uses Seatbelt and a
preallocated APFS disk image. Workers start reporting custody while the
isolated build probe is pending. The probe runs the same pinned, verified uv
as real isolated builds, writes its version through the sandbox, and unmounts
the volume before advertising support. Windows and workers without these
facilities or a usable copy-on-write view install in the attempt. Placement prefers
an eligible isolated route for the same variant. If the isolated staging or
sandbox fails, the worker reports the reason, withdraws isolated build
support until restart, and the queue can place the job to install in its
attempt without charging a retry. An installer failure follows the normal build
retry policy. Status and the worker log report a stable code, such as
`hash_mismatch` or `git_fetch_failed`. When multiple packages share a Git
repository, background preparation lets uv wait for the checkout lock up to
the build deadline. Foreground installation uses uv's default lock timeout.
A lock timeout reports `build_lock_timeout`.
Background preparation holds one setup permit, so uv installs wheels into the
environment with one thread (`UV_CONCURRENT_INSTALLS=1`) and downloads and
extracts at most eight at once (`UV_CONCURRENT_DOWNLOADS=8`). Foreground
installation and recipe build steps keep uv's defaults. These limits reduce
simultaneous writers, not the amount written.
If a wheel download stalls past uv's read window during extraction, the worker
waits and repeats the install with a longer window, keeping finished downloads.
A corrupt archive or a disk error still fails the build.

Stopping uv discards every wheel it is still downloading or unpacking. For a
`requirements.txt` made only of exact pins from public registries, builds
therefore get their wheels through the worker. uv still resolves, selects and installs them. The worker keeps each
verified archive by SHA-256, along with the bytes of unfinished ones, so the
next install on that worker continues where the last one stopped. An archive
reaches uv only after its whole digest matches. The archives count against
the disk floor and are evicted like other cache entries. uv downloads
directly when a pin needs a source build or another index, or when the
worker cannot keep the archives, for example with no room or an unwritable
cache directory. `uv.lock` installs outside verified wheel
images, and attempts that own their whole cache, also use uv directly.

If a Linux worker cannot create a launch view for an authored wheel lock
or isolated image, the attempt uses a writable copy inside the masked
wheel cache. The worker withdraws view support and reports the failure in
inventory and `myce status`. A worker restart can restore support after a
fresh view probe succeeds.
If the copy cannot be attached, the job waits on that worker with
`environment_not_ready` and keeps its loss history and qualification record.

uv and Pixi keep a source package's build directory in their cache, and
setuptools normally reuses files there by timestamp. A build that was killed
could therefore pass a truncated file to the next one. Every install, recipe
build step and extension setup on a worker now runs with a distutils user
config in its own `HOME` that makes setuptools rewrite those files. The
user's home and running jobs don't see it. The worker leaves an existing
`.pydistutils.cfg` in that directory alone. A package whose `setup.cfg` turns
`force` off keeps its own setting. The setting doesn't reach C libraries
declared through setuptools' `libraries` option, whose object files are still
reused by timestamp, or output that CMake, Meson, Cargo or a package's own
script leaves in its source tree. It also doesn't repair a damaged wheel that
uv has already cached.

## Discover CPU targets from locks

A non-production CPU entry with no `targets` runs where its lock covers:

- **Pixi:** the platforms listed in `pixi.toml` (`[workspace] platforms`).
- **uv:** set `tool.uv.environments` to `sys_platform`/`platform_machine`
  pairs and run `uv lock`; Mycelium reads the resulting `supported-markers`.

Unknown coverage leaves every machine type open. A type where the entry's first
run fails is skipped as a coverage finding
([entries without targets](adapter.md#entries-without-targets)).

## CPU tools with pixi

A `cpu` recipe serves CPU work on Linux and macOS, including a GPU host's CPU.
`cpu` doesn't make a Linux binary run on macOS; the recipe must support each
target. Choose CPU with `needs.platform: cpu`; `platform: any` never turns GPU
work into CPU work. A job whose platforms don't overlap its environment's
recipes is refused with `job_environment_platform_mismatch`. Pixi locks can
supply tools such as ffmpeg.

## Queue-visible environment library

An operator can publish named environments in a catalog that the queue reads at
startup (`myce queue --environment-config library/catalog.yaml`); relative
inputs resolve beside it, and a restart reloads it:

```yaml
environments:
  torch-cuda:
    cuda: {python: '3.12', lock_file: torch-cuda/requirements.txt}
  torch-xpu:
    xpu: {python: '3.12', lock_file: torch-xpu/uv.lock}
  cpu-tools:
    cpu: {backend: pixi, lock_file: cpu-tools/pixi.lock}
  llama-cpp:
    cuda: {binary: binaries/cuda/llama-cli}
    metal: {binary: binaries/metal/llama-cli}
  custom-gpu-tool:
    cuda: {build: ["/shared/build-gpu-tool", "--output", "{root}/bin"]}
```

Jobs select one by name (`environment: torch-cuda`). Each name maps platforms
to a recipe: Python (`python` and `lock_file`), Pixi, a `binary`, or a `build`
command that writes executables under `{root}/bin`. Submitted jobs keep the recipe they were frozen with.

## Cache, placement and failures

Workers keep environments in `--environment-cache` (default
`STATE_DIR/environment-cache`). The cache has no size of its own: it uses the
disk down to the floor, and a build that needs room evicts environments no
attempt is using right now, those nobody needs first and those production
needs last. A production-qualified extension (a registered version whose work
a project approved for production) counts as needed by production.
Placement prefers machines where the environment and model are already
ready, and estimates build time from measured builds. Idle
workers build environments for waiting jobs ahead of time.

A verified image (a wheel image or an isolated build, with its own Python)
is built once per kind of machine: the OS and its macOS major or glibc
version, the architecture and the platform. A worker that needs one it
doesn't have asks the queue's file store for it, and keeps asking until the
store answers. If no machine of its kind has published it, the worker adds
its machine to the image's list of wants and builds it itself. It then
publishes the image in the background if another machine of its kind is
reporting to the queue. Otherwise it publishes when it next uses the image
after such a machine appears or asks. An image only one machine can run is
never uploaded. An extension's image is the same for every project that
runs the extension, so its qualification check builds the image production
uses. The
published archive is a tar of the image, which works from any directory, and
the SHA-256 of that tar identifies the build. The
publisher keeps the archive in its file cache, like any other upload, so
peers can fetch it from there instead of from the queue. A fetching
worker unpacks the archive and checks the wheel records. It installs the image only if the result packs
back to the same digest. A missing, expired or mismatched publication is
a cache miss, and the worker builds. Images that refer to paths outside
themselves, such as a system Python, aren't published. Fetched images
count against the disk floor and are evicted like built ones.

Images in one cache store identical files once. Before a worker publishes
an image, it hard-links each file whose path, mode and bytes match a file
in an already published image. Published images are never written in
place, so no image can change another's files. Evicting an image keeps
every file that another image still links to.

A worker-side build failure can retry on another eligible worker. Status and
history report the build finding, including failures before the first attempt.
`myce status JOB --json` puts the finding in `execution_cause.detail_code`.
The reason includes the installer exit code when available. If the worker
recognizes only the exit, it reports `installer_exit`. The worker logs the
last 4 KiB of installer output locally. With job logging enabled,
`myce logs JOB` shows that tail, including preparation failures at attempt
zero. Anyone with the fleet token can read job logs. Set `logs: none` to
keep the installer output on the worker.
For `lock_newer_than_worker_tool`, update the worker's package manager or
regenerate the lock in a format the worker can read. Each worker's disk sweep frees
environments in the same order when its disk is tight.

## Command environment and native library precedence

Binding sets `MYCE_ENVIRONMENT_DIR` (`ROOT`). uv and binary recipes set
`VIRTUAL_ENV=ROOT/venv` and prepend `ROOT/venv/bin` and `ROOT/bin` to `PATH`;
Pixi applies the activation `pixi shell-hook` reported after install: its
`PATH` entries, `CONDA_PREFIX`, `[activation.env]` and what package activation
scripts set, such as a toolchain outside `bin/`. Then `PREFIX/lib`,
`PREFIX/lib64`, `ROOT/lib` and `ROOT/lib64` are prepended to
`LD_LIBRARY_PATH` on Linux or `DYLD_LIBRARY_PATH` on macOS (`PREFIX` is
`ROOT/venv` or Pixi's `CONDA_PREFIX`). macOS strips `DYLD_*` when a protected
system executable such as `/bin/sh` runs, so a payload that launches one may
lose them. The job also gets `run.env`, device selectors and the `MYCE_*`
attempt variables ([what a job sees](jobs.md#what-a-job-sees)); activation
can't override worker controls. Environment builds keep
the operator's uv index, mirror and concurrency settings (`UV_INDEX`,
`UV_DEFAULT_INDEX`, `UV_EXTRA_INDEX_URL`, `UV_LINK_MODE` and similar), but never
uv credentials, and drop any index setting containing `@`.

## Extension preparation and pixi

Extension variants declare named `environments` with the same recipe forms and
use them through `{env.NAME.python}` or `{env.NAME.root}`. Preparation runs
through the worker before the qualification check
([adapter](adapter.md#write-an-extension)).
