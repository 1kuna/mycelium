#!/bin/sh
# Build one set of attach programs from this checkout.
set -eu
out=${1:-artifacts/myce-hub}
mkdir -p "$out"
stage=$(mktemp -d "$out/.build.XXXXXX")
trap 'rm -rf "$stage"' EXIT
trap 'exit 130' INT TERM

build() {
    name=myce-$1-$2
    CGO_ENABLED=$3 GOOS=$1 GOARCH=$2 go build -trimpath -o "$stage/$name" ./v7/cmd
    sum=$(sha256sum "$stage/$name" 2>/dev/null || shasum -a 256 "$stage/$name")
    printf '%s %s\n' "${sum%% *}" "$name" >> "$stage/SHA256SUMS"
}

build linux amd64 0
build linux arm64 0
if [ "$(uname -s)/$(uname -m)" = Darwin/arm64 ]; then
    build darwin arm64 1
fi

# Publish the checksums last. An interrupted rebuild cannot validate a mix.
for program in "$stage"/myce-*; do
    mv "$program" "$out/"
done
mv "$stage/SHA256SUMS" "$out/"
printf 'Hub programs are in %s\n' "$out"
