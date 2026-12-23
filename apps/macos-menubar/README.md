# Mycelium for the macOS menu bar

The Apple silicon app includes the v7 worker. Enrollment uses the short
code from `myce invite --app`, finds the fleet on the local network, shows each
join step, and registers the Mac as personal and Off. On starts
the personal launch agent. Off signals the worker directly, so it works when
the fleet is out of reach. The app shows Stopping while jobs save, and **Stop
now** ends those too. Quit switches Off first.

Worker data can live on a chosen volume. Storage changes are available while
Off. The installed worker executable and credentials keep their system paths.
Lid-closed lending is tracked in [#2682](https://github.com/1kuna/mycelium/issues/2682).

## Install guide

See [GitHub Releases](https://github.com/1kuna/mycelium/releases) for the Apple
silicon app archive. Install guide pending.

## Maintainer build

From the repository root, on the signing Mac:

```sh
swift test --package-path apps/macos-menubar
python3 scripts/build-personal-mac.py --output /tmp/Mycelium-macOS-arm64.zip \
  --version RELEASE --notary-profile PROFILE
```

The builder uses the fleet Developer ID certificate. The app has its own
identifier, and the worker uses the fleet signing identifier at the existing
canonical launchd path. Dev builds must use a distinct worker identifier and
launchd label. `myce dev --joining` provides a loopback joining endpoint and
fake-device workers for local testing.
