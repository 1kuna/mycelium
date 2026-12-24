# Gate CPU environment

The full, quick and ad-hoc Go test entries freeze this committed recipe
directly from the checkout. It provides Go, Python 3.11, uv, Git and the
Python client's serving and agent dependencies on linux-64, linux-aarch64
and osx-arm64. Workers install with `pixi install --locked`.
`go-cgo` brings the C compiler the race detector needs. The host supplies
Bash and, on macOS, the SDK, so install Xcode or the Command Line Tools there.

To update the lock:

```sh
pixi lock --manifest-path env/mycelium-gate/pixi.toml
```

On macOS, run `./scripts/check-gate-env.sh` after environment changes. It enters
the locked environment and builds `./v7/cmd` with the race detector,
checking that cgo compiles and links with the native SDK.
