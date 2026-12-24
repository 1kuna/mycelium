#!/bin/bash
# Builds criu.cpio, which lets a Linux job move between machines while it runs: CRIU and
# its libraries, added to the job's guest. Run it on ARM Linux in a disposable container:
#   docker run --rm -v "$PWD/deploy/guest-freezer.sh:/build.sh:ro" -v "$PWD/out:/out" debian:trixie bash /build.sh
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq build-essential git ca-certificates pkg-config python3 python3-protobuf libprotobuf-dev \
	libprotobuf-c-dev protobuf-c-compiler protobuf-compiler libcap-dev libnl-3-dev libnet1-dev libaio-dev \
	uuid-dev libnftables-dev cpio >/dev/null
cd "$(mktemp -d)"
git clone -q --depth 1 -b v4.3.1 https://github.com/checkpoint-restore/criu
make -C criu -j"$(nproc)" criu >criu.log 2>&1 || { tail -30 criu.log; exit 1; }
mkdir -p pack/criu
cp criu/criu/criu pack/criu/criu; strip pack/criu/criu
ldd pack/criu/criu | grep -o '/[^ ]*' | sort -u | xargs -I{} cp -L {} pack/criu/
(cd pack && find . -mindepth 1 | sort | cpio -o -H newc --quiet) >/out/criu.cpio
