# Software environments

## Memory-backed disposable scratch

Jobs that create a large disposable working tree can set
`disk.memory_backed_scratch: true` beside `disk.scratch_bytes`. On a Linux
sandboxed worker, Mycelium gives the job an empty scratch view in a private
tmpfs and charges the declared scratch size to the job's host-memory
placement. Private staged inputs and environment views remain on their normal
protected volume. If scratch already contains anything besides the private
input directory, the launch keeps the ordinary scratch path. Disk reservation
is retained in both cases, so a job never trades memory safety for less disk
headroom. This mode requires a declared scratch size and is intended for
throwaway files, guest overlays and build intermediates. Results and
checkpoints keep their existing durable paths.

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
- **Pixi:** workers run `pixi install --frozen` with Pixi 0.81.0 and use
  the submitted lock. After editing the manifest, run `pixi lock` with a
  supported Pixi version before submitting.
  For ephemeral jobs, Pixi installs privately because packages can embed the
  installation path. It fetches missing packages from the URLs in the submitted
  lock. A completed private environment can be reused by the same attempt.
  For public wheels, an explicit Python version and a `uv.lock` or hash-pinned
  `requirements.txt` allow reuse of the whole image.

An npm recipe freezes `package-lock.json` and the adjacent `package.json`. If both `pixi.toml` and `pixi.lock` are present beside them, Mycelium installs the default Pixi environment first and uses its tools before the worker’s tools. Without that Pixi layer, only machines with `node` and `npm` on their worker’s `PATH` can take the job. The default environment’s locked platforms determine eligible operating systems and architectures when the lock declares them. It runs `npm ci` from the frozen recipe and links the read-only package tree as `node_modules` in the package directory inside the attempt’s staged work tree. A different `run.workdir` inside that tree also gets the link for commands that use `./node_modules`. For a lock from outside the staged tree, the worker links the packages at the in-tree workdir or work root. Existing `node_modules` entries take precedence. Node’s ESM imports and CommonJS `require` resolve packages through normal directory lookup, and package executables are on `PATH`. Keep runtime writes in the attempt’s writable directories.

Submission checks the npm manifest, lock structure and optional Pixi file
pair together. A proven recipe fault ends the job
with the available findings and one completion. An unclassified environment
build failure prefers another eligible machine within the infrastructure retry
budget. A read-only npm cache uses Seatbelt or filesystem ACLs on macOS and
bubblewrap on eligible Linux workers.

`myce status JOB --json` shows the frozen lock's digests as `environment_lock`.
Without an environment, the command uses the worker's installed tools; list
them in `needs.tools`. Mycelium supplies
`uv`, `uvx`, `node`, `npm` and `npx` when an entry names them.

## Reuse prebuilt Python wheels

[Upload and lock private wheels](../skills/mycelium/references/submit.md#prebuilt-python-wheels)
under the submitting project. Workers verify every selected artifact against
the SHA-256 pin before installing without build code or attempt files. The
worker publishes the completed image and uses copy-on-write views for
attempts. The queue keys images with uploaded wheels by project and recipe.
Public-only wheel plans use shared image keys.

For ephemeral jobs with only exact default-registry pins in
`requirements.txt` (for example, `packaging==25.0`), a worker with protected
views can build an image after grant. When a pin lacks a hash, each attempt
refreshes the registry's list of candidate wheels. The worker reuses the
image if every installed wheel's digest still appears under its package
and version. Changes to unused candidates leave the image usable. A new
selection gets a separate image. The worker checks each downloaded
wheel and any hashes you supplied. If resolution fails, source builds are
needed or the worker cannot provide a view, the job uses ordinary preparation.

Project wheel uploads are durable queue package assets and use the queue
volume's disk floor. Worker images follow the regular cache eviction policy.
Project scope is based on the submitting project name and the existing
fleet credential, which grants access to the queue. See
[native isolation](native-isolation.md) for the host trust boundary.

## Reuse Python builds from source

Workers advertising `isolated_environment_builds: ready` prepare frozen
`uv.lock` and requirements recipes before granting work. Pin registry
requirements to exact versions with SHA-256 hashes. Use a full commit for
Git or an explicit URL and SHA-256 for a source archive in
`requirements.txt`. When the file has such links or index lines, its
pins and wheel links from PyPI or PyTorch need no hash: the first build decides
which files an exact version means, and later attempts of an ephemeral job
reuse that image. A file with a `git+ssh` link installs for each attempt instead,
because the build sandbox can't see the worker's SSH key. Public wheel images are shared. Private packages and
source builds use a project and recipe identity. Jobs use attempt-owned
copy-on-write views. The same rule applies to named Python locks used by
an extension's main command or sidecars. Cache trim protects ordinary recipes
and isolated images for each extension's most recently registered version,
versions referenced by queued or running work, and versions that ran in a
production attempt within the last seven days.

When every package has a wheel on a public registry, no package code runs
during the install, and what it writes is known in advance. The worker
downloads and verifies each wheel, reserves the room it unpacks to, and only
then hands it to uv. uv installs in the same sandbox, in a folder on the
worker's own disk, and the finished image is moved into place without a copy.
Kept downloads take their room from the build's own reservation. When the
machine has room for the environment but not for the downloads too, the build
uses a volume like any other and uv downloads directly. When the environment
itself can't fit, the build reports `build_disk_limit` and waits for a larger
reservation, with its downloads kept.

A requirements file whose other packages come from Git or a source archive
installs the same way, after those few packages are built into wheels on a
volume of their own.

The build then compiles the image's Python files, so jobs don't compile their
imports at every start. The installed image is checked first, so running out of
disk or memory while compiling only leaves files without bytecode. So does a
busy machine: because a job is waiting, no more files are started after 30
seconds, and only those already being compiled are finished.
Images built before this change keep working as they are.

Any other build can run package code, so it gets a private writable volume
that refuses writes past its reservation. It can use system tools, read-only
build tools and the network. The worker sizes the volume from the same recipe's last
measurement when available. Otherwise it uses 512 MiB for Python, tools
and filesystem overhead plus three times the source archive sizes and
the sizes of wheels that could run on the worker's OS and architecture
when that worker advertises support for the smaller estimate. Other
workers count every wheel. The estimate includes wheels with unfamiliar
platform tags. The factor covers downloading, unpacking and building.
When `uv.lock` supplies no usable sizes, staging starts with 1 GiB.
That size is only a start. A lock can leave out the size of its largest
wheels, as locks from the PyTorch index do.
Admission reserves room above the disk floor for the build volume and a
verified copy of the same size. While the installer runs, the worker
reserves more for both and gives it to the mounted volume before it fills,
so the installer continues without a restart. A build that no production job
waits for never evicts files that production reads. The volume can grow to
twice its first size, or to 16 GiB if that is more, as far as the host can
make room. On macOS it can't pass half the room that was free when it was
made. A build that fills its whole volume records a larger size, and the next
try gets a volume four times as large, or less if the host could not make
room for that.
The worker holds that room until the build and its staging cleanup finish,
so builds and other writers share the same disk budget. The volume refuses
a write past what its build has reserved.
Status gives the required and available bytes when the build is waiting for
disk. If an installer fills the volume faster than it grows, the worker
doubles the volume and repeats that installer step with its finished
downloads still there. When the host has no more room to give, the build
reports `build_disk_limit`, the worker records a reservation a quarter
larger, and the build retries when that fits. This never counts against the
build retry budget.
Linux uses bubblewrap and an ext4 backing
file mounted with `fuse2fs`. The worker needs `mke2fs`, `fusermount3` and
access to `/dev/fuse`. A missing tool such as `fuse2fs` appears by name in
worker inventory and `myce status`. Install it on the worker's `PATH` and
restart the worker to rerun the capability probe. macOS uses Seatbelt and a
sparse APFS disk image. Workers start reporting custody while the
isolated build probe is pending. The probe runs the same pinned, verified uv
as real isolated builds, writes its version through the sandbox, and unmounts
the volume before advertising support. Windows and workers without these
facilities or a usable copy-on-write view use ordinary preparation. Placement prefers
an eligible isolated route for the same variant. If the isolated staging or
sandbox fails, the worker reports the reason, withdraws isolated build
support until restart, and the queue can use ordinary preparation without
charging the job a retry. An installer failure follows the normal build
retry policy. Status and the worker log report a stable code, such as
`hash_mismatch` or `git_fetch_failed`. When multiple packages share a Git
repository, background preparation lets uv wait for the checkout lock up to
the build deadline. Foreground installation uses uv's default lock timeout.
A lock timeout reports `build_lock_timeout`.
Background preparations run beside each other, so uv installs wheels into the
environment with one thread (`UV_CONCURRENT_INSTALLS=1`) and downloads and
extracts at most eight at once (`UV_CONCURRENT_DOWNLOADS=8`). Foreground
installation and recipe build steps keep uv's defaults. These limits reduce
simultaneous writers, not the amount written.
If a wheel download stalls past uv's read window during extraction, the worker
waits and repeats the install with a longer window, keeping finished downloads.
A corrupt archive or a disk error still fails the build.

Stopping uv discards every wheel it is still downloading or unpacking. Shared
installs of a `requirements.txt` made only of exact pins from public
registries, and isolated image builds of such a file or of a `uv.lock` whose
packages all have public wheels, therefore get their wheels through the
worker. uv still resolves, selects and installs them. The worker keeps each
verified archive by SHA-256, along with the bytes of unfinished ones, so the
next install on that worker continues where the last one stopped. An archive
reaches uv only after its whole digest matches. The archives count against
the disk floor and are evicted like other cache entries. uv downloads
directly when a pin needs a source build or another index, or when the
worker cannot keep the archives, for example with no room or an unwritable
cache directory. Other `uv.lock` installs, and attempts that own their whole cache, also use uv directly.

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

## Cache, placement and failures

Workers keep environments in their own cache folder. The cache has no size of its own: it uses the
disk down to the floor, and a build that needs room evicts environments no
attempt is using right now, those nobody needs first and those production
needs last. A production-qualified extension (a registered version whose work
a project approved for production) counts as needed by production.
Placement prefers machines where the environment and model are already
ready, and estimates build time from measured builds. Idle
workers build environments for waiting jobs ahead of time.

A verified image (a wheel image or an isolated build, with its own Python)
is built once per OS, architecture and platform. A worker that needs one
it doesn't have asks the queue's file store for it. If no machine of its
kind has published it, the worker adds its machine to the image's list of
wants and builds it itself. A worker that holds the image, including one
that asked for it before building it, publishes it the next time it uses
it if another machine is on that list. The
published archive is a tar of the image with its own path replaced by a
placeholder, and the SHA-256 of that tar identifies the build. The
publisher keeps the archive in its file cache, like any other upload, so
peers can fetch it from there instead of from the queue. A fetching
worker unpacks the archive, rewrites the paths for its own cache and
checks the wheel records. It installs the image only if the result packs
back to the same digest. A missing, expired or mismatched publication is
a cache miss, and the worker builds. Images that refer to paths outside
themselves, such as a system Python, aren't published. Nor are images with a
package that was compiled during the build, which may not run on another
processor or system version. Fetched images count against the disk floor and are evicted like built ones.

Images in one cache store identical files once. Before a worker publishes
an image, it hard-links each file whose path, mode and bytes match a file
in an already published image. Published images are never written in
place, so no image can change another's files. Evicting an image keeps
every file that another image still links to.

A worker-side build failure can retry on another eligible worker. Status and
history report the build finding, including failures before the first attempt.
`myce status JOB --json` puts the finding in `execution_cause.detail_code`.
The reason includes the installer exit code when available. If the worker
recognizes only the exit, it reports `installer_exit`. When a package has no
build for the machine's platform, it reports `package_platform_unsupported`.
That machine isn't offered the job again. The job runs on a machine that can
install the packages, or fails with that code when there is none.

When the installer finds that the packages can't be installed as pinned, the
job fails on its first try with `packages_unsolvable`. Examples are a pin that
needs a newer Python, a version that doesn't exist, two pins that conflict, and
an npm or Pixi lock that doesn't match its manifest. The status gives the
installer's reason, unless the job sets `logs: none`. Change the packages or the
Python version, update the lock and resubmit. A job whose other variant has a
different lock still tries that one. An index that is unreachable, refuses the
request or returns an error isn't such a finding, so the install is retried.

The worker logs the last 4 KiB of installer output locally. With job logging enabled,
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
scripts set, such as a toolchain outside `bin/`. On a Linux worker that has its
own `LD_LIBRARY_PATH`, such as one with a GPU toolkit, `PREFIX/lib`,
`PREFIX/lib64`, `ROOT/lib` and `ROOT/lib64` come before the worker's folders
(`PREFIX` is `ROOT/venv` or Pixi's `CONDA_PREFIX`), so the toolkit can't replace
a library the environment locked. Elsewhere the variable stays unset. A
`LD_LIBRARY_PATH` set in `run.env` comes first, and one in an extension's `env`
replaces the whole path. An installed oneAPI compiler (`icpx`) stays off a job's
`PATH` when the environment locks another version of SYCL, because PyTorch would
build with it for the wrong one. A job that lists `icpx` under `tools`, or sets
the paths in `run.env`, still gets it. The job also gets
`run.env`, device selectors and the `MYCE_*` attempt variables
([what a job sees](jobs.md#what-a-job-sees)); activation can't override worker
controls. Environment builds keep
the operator's uv index, mirror and concurrency settings (`UV_INDEX`,
`UV_DEFAULT_INDEX`, `UV_EXTRA_INDEX_URL`, `UV_LINK_MODE` and similar), but never
uv credentials, and drop any index setting containing `@`.

## Extension preparation and pixi

Extension variants declare named `environments` with the same recipe forms and
use them through `{env.NAME.python}` or `{env.NAME.root}`. Preparation runs
through the worker before the qualification check
([adapter](adapter.md#write-an-extension)).
