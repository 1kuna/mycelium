# Warm Go build cache

When Mycelium supplies Go for an ordinary project command, it defaults to
`GOFLAGS="-trimpath -count=1"`. This lets Go reuse compiled packages across
checkout folders while running the tests again. Go command flags win. To
keep full paths, use `myce run -- go test -trimpath=false ./...`. Setting
`GOFLAGS` yourself, even to an empty value, replaces both defaults.

Trimming changes file names in stack traces. Mycelium keeps full paths when
it sees caller lookups such as `runtime.Caller` in the sent Go source.
It can miss code generated later or in downloaded dependencies.

Ordinary Linux jobs using the same worker home can already read and write
the same Go cache. Use this only among trusted jobs. Non-ephemeral production
jobs can share that home too. Production and ephemeral jobs keep their
existing flags. An ephemeral job gets a private home. Jobs with separate
accounts or scratch caches may still start cold.

On macOS, a worker can build the standard library once when it prepares
Mycelium’s Go toolchain. Ordinary jobs using the default trimmed paths and
a separate job account get a verified, writable APFS clone in their temporary
folder. An explicit `GOCACHE` or `GOCACHEPROG` takes precedence. Nothing
flows back from jobs. If the clone is unavailable or damaged, Go builds
normally. The worker logs `started with a private Go standard library cache`
when it supplies a clone.

## Optional project seed for a private build cache

A trusted project can opt in to a read-only seed of compiled packages. Each
attempt gets its own verified copy. Changes to the copy stay in the attempt.
This is useful when the worker does not keep a Go build cache between jobs.

On an M-series Mac with Go 1.25.6, `go vet` over three Mycelium packages took
3.4–3.6 s with an empty cache and 0.75–0.79 s with a seed packed from it. A
separate standard-library program built in 3.0–3.5 s cold and 0.77–0.81 s
from the same seed. Each seeded time includes 0.5 s to clone and verify the
122 MiB seed.

## Use it

1. From the project root, copy the helper into a scripts directory and
   commit it. It uses Python 3.9 or newer, Go and the system copy tools
   on macOS or GNU/Linux.

   ```sh
   mkdir -p scripts
   myce skill show scripts/go-cache-seed.py > scripts/go-cache-seed.py
   ```
2. On a trusted machine, from a reviewed commit, compile what the jobs build:

   ```sh
   python3 scripts/go-cache-seed.py pack .cache/gocache-linux-amd64.tar.gz -- go test -run '^$' ./...
   ```

   Use the same toolchain, OS and architecture as the target workers and the
   same build flags as the job, such as `-race` or `CGO_ENABLED`. Make one seed
   per target. `pack` prints the `shared_inputs` block and the `--tree` digest.
3. Keep the seed out of Git (ignore `.cache/`). Declare it in the entry with
   its digest and wrap the command:

   ```yaml
   entries:
     test-linux-amd64:
       class: test
       targets: [{os: linux, arch: amd64, platform: cpu}]
       advanced: {disk: {min_scratch_bytes: M}}
       run:
         command: [python3, scripts/go-cache-seed.py, exec, --tree, TREE_SHA256,
                   --bytes, "M", --, go, test, -count=1, ./...]
       shared_inputs:
         gocache: {local: .cache/gocache-linux-amd64.tar.gz, sha256: ARCHIVE_SHA256,
                   size_bytes: N, archive: tar.gz, unpacked_bytes: M}
   ```

   Use the printed unpacked size for `M`. Raise the scratch minimum to
   include additional build and test space when needed. The wrapper
   checks the size before copying. `myce run --entry` uploads the file and refuses a
   file whose digest differs. A seed on the NAS uses `nas: PATH` in place of
   `local`. Make one entry per target, since each seed serves one OS and
   architecture. With a local archive, [smoke](portability.md#smoke-test-the-frozen-source)
   unpacks the seed under the same byte limit as a worker.

## What it guarantees

- The worker verifies the archive's SHA-256 and unpacks it once per host.
  `exec` copies it into `$MYCE_SCRATCH_DIR/go-build`. It uses APFS clones on
  macOS and reflinks on Linux filesystems that support them, and copies
  otherwise. The copy is removed with the attempt.
- `exec` checks every file in its private copy against `--tree` before it runs
  the command. A missing, added, changed or symlinked entry exits 3 without
  running the command. Always point Go at the private copy. Writing to the
  shared input can break verification for subsequent jobs.
- A seed for another Go version, OS or architecture leaves the cache empty
  and says so on stderr. The build still runs, uncached.
- Seeds never hold test results (`pack` adds `-count=1`), so tests always run.
- `exec` adds `-trimpath` to `GOFLAGS`, which `pack` also uses. Go then keys
  packages by module path and version instead of their folder, so the seed
  matches in every attempt folder and other projects' builds. A build without
  `-trimpath` matches nothing in the seed.

## Limits

- Trust: anyone who can produce a seed can put compiled code into your builds.
  Pack seeds only on machines and commits you trust. A seed made by a job's
  own output is not trusted.
- Paths in binaries and stack traces are module-relative because of
  `-trimpath`.
- Repack when the Go version, native libraries or dependencies change.
- Disk: without clone support the copy uses the seed's `unpacked_bytes` in
  scratch, in addition to the build's own use.
- Windows is not supported.
