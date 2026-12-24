#!/bin/bash
# SPDX-License-Identifier: GPL-2.0-only
# Builds criu.cpio, which lets a Linux job move between machines while it runs: CRIU and
# its libraries, added to the job's guest. guest-freezer-track.c is our addition to it.
# Run it on ARM Linux in a disposable container:
#   docker run --rm -v "$PWD/deploy:/deploy:ro" -v "$PWD/out:/out" debian:trixie bash /deploy/guest-freezer.sh
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq build-essential git ca-certificates pkg-config python3 python3-protobuf libprotobuf-dev \
	libprotobuf-c-dev protobuf-c-compiler protobuf-compiler libcap-dev libnl-3-dev libnet1-dev libaio-dev \
	uuid-dev libnftables-dev cpio >/dev/null
cd "$(mktemp -d)"
git clone -q --depth 1 -b v4.3.1 https://github.com/checkpoint-restore/criu
cp "$(dirname "$0")/guest-freezer-track.c" criu/criu/track.h
python3 - <<'END'
import re
def change(name, *pairs):
    p = "criu/criu/" + name
    s = open(p).read()
    for old, new in pairs:
        s, n = re.subn(old, new, s, count=1)
        assert n == 1, (name, old)
    open(p, "w").write(s)
change("mem.c",
    (r'(?=\nstatic int task_reset_dirty_track)', '\n#include "track.h"\n'),
    (r'static int (?=task_reset_dirty_track)', 'static int __maybe_unused '),
    (r'(page_info->softdirty = )(.*?) & PAGE_IS_SOFT_DIRTY;', r'\1written(\2);'),
    (r'task_reset_dirty_track\(item->pid->real\);', 'track_writes(item->pid->real, vma_area_list);'))
change("include/mem.h", (r'(?=extern int do_task_reset_dirty_track)', 'extern int open_track(struct parasite_ctl *ctl, int pid);\n'))
change("pagemap-cache.c", (r'PAGE_IS_SWAPPED \| PAGE_IS_SOFT_DIRTY', 'PAGE_IS_SWAPPED | PAGE_IS_WRITTEN'))
change("parasite-syscall.c",
    (r'(?s)(parasite_infect_seized\(.*?)(?=\tif \(fault_injected\(FI_NO_MEMFD\)\))', r'\1\tif (open_track(ctl, pid))\n\t\treturn NULL;\n\n'))
change("kerndat.c", (r'(static int kerndat_get_dirty_track\(void\)\n\{)', r'static int kerndat_get_dirty_track(void)\n{\n\tkdat.has_dirty_track = kdat.has_pagemap_scan;\n\treturn 0;\n}\n\nstatic int __maybe_unused soft_dirty_track(void)\n{'))
END
make -C criu -j"$(nproc)" criu >criu.log 2>&1 || { tail -30 criu.log; exit 1; }
mkdir -p pack/criu
cp criu/criu/criu pack/criu/criu; strip pack/criu/criu
ldd pack/criu/criu | grep -o '/[^ ]*' | sort -u | xargs -I{} cp -L {} pack/criu/
(cd pack && find . -mindepth 1 | sort | cpio -o -H newc --quiet) >/out/criu.cpio
