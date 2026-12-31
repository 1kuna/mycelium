package probe

import (
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
)

func putControl(t *testing.T, group, name, value string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(group, name), []byte(value+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestCgroupMemoryCapsHostAndUsesParentHeadroom(t *testing.T) {
	parent, leaf := t.TempDir(), t.TempDir()
	groups := []string{leaf, parent}
	putControl(t, leaf, "cgroup.controllers", "")
	putControl(t, parent, "cgroup.controllers", "")
	putControl(t, leaf, "memory.max", "8192")
	putControl(t, leaf, "memory.current", "4096")
	putControl(t, parent, "memory.max", "12288")
	putControl(t, parent, "memory.current", "10240")

	host := contract.Pool{CapacityBytes: 65536, FreeBytes: 16384}
	pool, scope, err := limitMemory(host, groups, true)
	if err != nil || scope != parent || pool.CapacityBytes != 8192 || pool.FreeBytes != 2048 {
		t.Fatalf("parent headroom with a tighter leaf ceiling: %+v, scope is parent: %t, err: %v", pool, scope == parent, err)
	}
	host.FreeBytes = 256
	pool, scope, err = limitMemory(host, groups, true)
	if err != nil || scope != "" || pool.CapacityBytes != 8192 || pool.FreeBytes != 256 {
		t.Fatalf("host shortage: %+v, scope %q, err: %v", pool, scope, err)
	}
	putControl(t, parent, "memory.high", "6144")
	pool, _, err = limitMemory(host, groups, true)
	if err != nil || pool.CapacityBytes != 8192 || pool.FreeBytes != 0 {
		t.Fatalf("parent throttle threshold: %+v, err: %v", pool, err)
	}
	if err := os.Remove(filepath.Join(parent, "memory.current")); err != nil {
		t.Fatal(err)
	}
	if _, scope, err := limitMemory(host, groups, true); scope != parent || err == nil {
		t.Fatal("a finite limit without a usage reading must not use host availability")
	}
	putControl(t, parent, "memory.max", "unreadable")
	if _, _, err := limitMemory(host, groups, false); err == nil {
		t.Fatal("an invalid limit must not be reported as unlimited")
	}
}

func TestCgroupCPUQuotaAndAffinity(t *testing.T) {
	parent, leaf := t.TempDir(), t.TempDir()
	groups := []string{leaf, parent}
	putControl(t, leaf, "cpu.max", "max 100000")
	putControl(t, parent, "cpu.max", "200000 100000")
	if cpu, err := limitedCPU(32, groups); err != nil || cpu.cores != 2 || cpu.group != parent || cpu.room(cpu.cores) != 2 {
		t.Fatalf("parent quota: %+v, %v", cpu, err)
	}
	if cpu, err := limitedCPU(1, groups); err != nil || cpu.cores != 1 || cpu.group != "" {
		t.Fatalf("affinity tighter than quota: %+v, %v", cpu, err)
	}
	putControl(t, parent, "cpu.max", "50000 100000")
	if cpu, err := limitedCPU(32, groups); err != nil || cpu.cores != 1 || cpu.group != parent || cpu.room(cpu.cores) != .5 {
		t.Fatalf("fractional quota: %+v, %v", cpu, err)
	}
	putControl(t, parent, "cpu.max", "max 100000")
	if cpu, err := limitedCPU(32, groups); err != nil || cpu != (cpuSource{cores: 32}) {
		t.Fatalf("unlimited CPU: %+v, %v", cpu, err)
	}
	putControl(t, parent, "cpu.max", "bad")
	if _, err := limitedCPU(32, groups); err == nil {
		t.Fatal("invalid CPU quota must not be reported as unlimited")
	}
}

func TestCPUSetUsesOnlyItsProcessors(t *testing.T) {
	data := []byte("cpu 10 0 0 30 0 0 0 0\ncpu0 0 0 0 20 0 0 0 0\ncpu1 10 0 0 10 0 0 0 0")
	busy, total, err := readCPUList(data, "1")
	if busy != 10 || total != 20 || err != nil {
		t.Fatalf("CPU set counters: %d/%d, %v", busy, total, err)
	}
}

func TestCudaDevicePresence(t *testing.T) {
	node := filepath.Join(t.TempDir(), "nvidia0")
	if cudaDevicePresent("", true) || cudaDevicePresent(node, true) || !cudaDevicePresent(node, false) {
		t.Fatal("an isolated missing device should be omitted and a host device still diagnosed")
	}
	if err := os.Symlink(os.DevNull, node); err != nil {
		t.Fatal(err)
	}
	if !cudaDevicePresent(node, true) {
		t.Fatal("keep faults for a GPU that has a device node")
	}
}

func TestMissingExpectedControlsDoNotBecomeUnlimited(t *testing.T) {
	group := t.TempDir()
	putControl(t, group, "cgroup.controllers", "cpu memory")
	putControl(t, group, "cgroup.type", "domain")
	if _, err := groupLimit(group, "memory.max"); err == nil {
		t.Fatal("missing memory.max for a delegated controller must fail")
	}
	if _, err := limitedCPU(32, []string{group}); err == nil {
		t.Fatal("missing cpu.max for a delegated controller must fail")
	}
}
