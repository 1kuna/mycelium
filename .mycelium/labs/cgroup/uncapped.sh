#!/usr/bin/env bash
set -euo pipefail
fixture=v7/probe/uncapped_wire_proof_linux_test.go
if [[ -e "$fixture" || -L "$fixture" ]]; then
    echo "The test fixture already exists: $fixture" >&2
    exit 1
fi
proof=$(mktemp -d)
container=
cleanup() {
    if [[ -n "$container" ]]; then docker rm -f "$container" >/dev/null; fi
    rm -f "$fixture"
    rm -rf "$proof"
}
trap cleanup EXIT
mkdir "$proof/live"
tar -xzf live.tar.gz -C "$proof/live"
cp .mycelium/labs/cgroup/uncapped.go.txt "$fixture"
cp "$fixture" "$proof/live/$fixture"
CGO_ENABLED=0 GOMAXPROCS=2 go test -c -o "$proof/current" ./v7/probe
(cd "$proof/live" && CGO_ENABLED=0 GOMAXPROCS=2 go test -c -o "$proof/baseline" ./v7/probe)
container=$(docker create ubuntu:24.04 bash -ec '/current -test.run "^TestUncappedWireProof$" >/tmp/current; /baseline -test.run "^TestUncappedWireProof$" >/tmp/baseline; sed -n "s/^UNCAPPED //p" /tmp/current >/tmp/current.json; sed -n "s/^UNCAPPED //p" /tmp/baseline >/tmp/baseline.json; test -s /tmp/current.json; cmp /tmp/current.json /tmp/baseline.json; echo "Uncapped inventory, pools and available RAM match byte for byte"')
docker cp "$proof/current" "$container:/current"
docker cp "$proof/baseline" "$container:/baseline"
docker start -a "$container"
