# Gate CPU environment

The full, quick and ad-hoc Go test entries freeze this committed recipe
directly from the checkout. It provides Go, Python 3.11, uv and Git on linux-64,
linux-aarch64 and osx-arm64. Workers install with `pixi install --locked`.
Linux selects `go-cgo`, including a C compiler and sysroot, for the race
detector. The host supplies Bash. On macOS, Xcode or the Command Line Tools
provide the native SDK.

To update the lock:

```sh
pixi lock --manifest-path env/mycelium-gate/pixi.toml
```

On macOS, run `./scripts/check-gate-env.sh` after environment changes. It enters
the locked environment and builds `./v7/cmd` with CGO enabled, checking that
the activated C compiler works with the native SDK.
