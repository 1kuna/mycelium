#!/bin/bash
# Builds what a movable command's guest needs, inside a disposable container:
#   docker run --rm -v "$PWD/v7/carry/guest:/s:ro" -v OUT:/out debian:trixie bash /s/build.sh
# OUT gets Image (the kernel), criu.cpio (CRIU and its libraries, one extra initrd) and
# blank.zst (an empty disk).
set -euo pipefail
LINUX=6.12.123
LINUX_SHA256=${LINUX_SHA256:-}
CRIU=v4.3.1
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq build-essential git bc bison flex libssl-dev libelf-dev xz-utils curl python3 pkg-config \
	libprotobuf-dev libprotobuf-c-dev protobuf-c-compiler protobuf-compiler python3-protobuf libcap-dev \
	libnl-3-dev libnet1-dev libaio-dev uuid-dev libnftables-dev cpio kmod e2fsprogs zstd >/dev/null
W=${WORK:-/tmp/w}; mkdir -p "$W" /out; cd "$W"

[ -d criu ] || git clone -q --depth 1 -b $CRIU https://github.com/checkpoint-restore/criu
make -C criu -j"$(nproc)" criu >criu.log 2>&1 || { tail -30 criu.log; exit 1; }
rm -rf pack; mkdir -p pack/criu
cp criu/criu/criu pack/criu/criu; strip pack/criu/criu
ldd pack/criu/criu | grep -o '/[^ ]*' | sort -u | xargs -I{} cp -L {} pack/criu/
(cd pack && find . -mindepth 1 | sort | cpio -o -H newc --quiet) >/out/criu.cpio

[ -f linux.tar.xz ] || curl -fsSL -o linux.tar.xz https://cdn.kernel.org/pub/linux/kernel/v6.x/linux-$LINUX.tar.xz
[ -z "$LINUX_SHA256" ] || echo "$LINUX_SHA256  linux.tar.xz" | sha256sum -c -
[ -d linux-$LINUX ] || tar xf linux.tar.xz
cd linux-$LINUX
# A program may pick instructions once, at its start, and then move. Tell it only about
# those that every arm64 computer we support has.
python3 - <<'PY'
import re
p = 'arch/arm64/kernel/cpufeature.c'
s = open(p).read()
for cap in 'SM3 SM4 DGH ECV WFXT RPRES AFP'.split():
    s = re.sub(r'\n[^\n]*KERNEL_HWCAP_%s\),' % cap, '', s)
for field in ('ISAR0_EL1_SM4', 'ISAR0_EL1_SM3', 'ISAR1_EL1_DGH', 'ISAR2_EL1_WFxT', 'ISAR2_EL1_RPRES', 'MMFR0_EL1_ECV', 'MMFR1_EL1_AFP'):
    s = re.sub(r'FTR_VISIBLE(, [^\n]*ID_AA64%s_SHIFT)' % field, r'FTR_HIDDEN\1', s)
open(p, 'w').write(s)
PY
make defconfig >/dev/null
for c in MODULES DRM SOUND WLAN MEDIA_SUPPORT USB_SUPPORT NFS_FS MTD CAN BT HWMON STAGING IIO INFINIBAND XEN KVM VIRTUALIZATION ARM64_SVE ARM64_SME ARM64_PTR_AUTH ARM64_MTE; do scripts/config --disable $c; done
for c in $(sed -n 's/^config \(ARCH_[A-Z0-9_]*\)$/\1/p' arch/arm64/Kconfig.platforms); do scripts/config --disable $c; done
for c in EXPERT CHECKPOINT_RESTORE NAMESPACES USER_NS PID_NS NET_NS UTS_NS IPC_NS TIME_NS UNIX_DIAG INET_DIAG INET_UDP_DIAG \
	PACKET_DIAG NETLINK_DIAG TUN USERFAULTFD SECCOMP SECCOMP_FILTER \
	VIRTIO_MMIO VIRTIO_MMIO_CMDLINE_DEVICES VIRTIO_PCI VIRTIO_BLK VIRTIO_NET VIRTIO_CONSOLE VIRTIO_VSOCKETS VSOCKETS VIRTIO_BALLOON HW_RANDOM_VIRTIO \
	FUSE_FS FUSE_PASSTHROUGH OVERLAY_FS EXT4_FS TMPFS TMPFS_XATTR TMPFS_POSIX_ACL DEVTMPFS DEVTMPFS_MOUNT BLK_DEV_INITRD BINFMT_MISC \
	SERIAL_8250 SERIAL_8250_CONSOLE SERIAL_OF_PLATFORM SERIAL_AMBA_PL011 SERIAL_AMBA_PL011_CONSOLE IP_PNP IP_PNP_DHCP VMGENID PTP_1588_CLOCK_KVM RTC_DRV_PL031 \
	NETFILTER NETFILTER_ADVANCED NETFILTER_NETLINK NF_CONNTRACK NF_CT_NETLINK NF_TABLES NF_TABLES_INET NF_TABLES_IPV4 NF_TABLES_IPV6 NFT_CT NFT_REJECT; do scripts/config --enable $c; done
scripts/config --set-val NR_CPUS 64 --enable ARM64_4K_PAGES --set-val DEBUG_INFO_NONE y
make olddefconfig >/dev/null
nice make -j"$(nproc)" Image >../kernel.log 2>&1 || { tail -30 ../kernel.log; exit 1; }
cp arch/arm64/boot/Image /out/Image; cp .config /out/config
for c in CHECKPOINT_RESTORE FUSE_PASSTHROUGH OVERLAY_FS VIRTIO_VSOCKETS SECCOMP_FILTER TMPFS_XATTR USER_NS PID_NS NET_NS VIRTIO_BALLOON EXT4_FS NF_TABLES TIME_NS BINFMT_MISC; do
	grep -q "^CONFIG_$c=y" .config || { echo "missing $c"; exit 1; }; done

# An empty disk, laid out as pack.go does: offset, length, bytes; then the size and zero.
rm -f "$W/blank"; truncate -s 64G "$W/blank"
mke2fs -q -t ext4 -O ^has_journal -m 0 -E lazy_itable_init=1,nodiscard "$W/blank"
python3 - "$W/blank" <<'PY' | zstd -q -f -o /out/blank.zst
import os, struct, sys
f = os.open(sys.argv[1], os.O_RDONLY); size = os.fstat(f).st_size; off = 0; P = 65536
while True:
    try: data = os.lseek(f, off, os.SEEK_DATA)
    except OSError: break
    end = os.lseek(f, data, os.SEEK_HOLE); off = data // P * P
    while off < end:
        b = os.pread(f, P, off)
        if b.strip(b'\0'): sys.stdout.buffer.write(struct.pack('<QI', off, len(b)) + b)
        off += P
sys.stdout.buffer.write(struct.pack('<QI', size, 0))
PY
cd /out && sha256sum Image criu.cpio blank.zst
