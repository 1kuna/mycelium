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

After changing it, run the full gate on a Mac worker too, which builds with the
race detector and the native SDK:

```sh
myce run --entry mycelium-gate-full-darwin-arm64
```
