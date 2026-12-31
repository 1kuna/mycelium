package probe

import (
	"os"
	"path/filepath"
	"testing"
)

func putControl(t *testing.T, group, name, value string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(group, name), []byte(value+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestCgroupMemoryPairsEachLimitWithItsUsage(t *testing.T) {
	parent, leaf := t.TempDir(), t.TempDir()
	groups := []string{leaf, parent}
	putControl(t, leaf, "memory.max", "8192")
	putControl(t, leaf, "memory.current", "4096")
	putControl(t, leaf, "memory.stat", "inactive_file 1024")
	putControl(t, parent, "memory.max", "12288")
	putControl(t, parent, "memory.current", "10240")
	putControl(t, parent, "memory.stat", "inactive_file 512")

	pool, scope, err := limitedMemory(65536, groups)
	if err != nil || scope != parent || pool.CapacityBytes != 8192 || pool.FreeBytes != 2560 || pool.ReclaimableBytes != 512 {
		t.Fatalf("parent headroom with a tighter leaf ceiling: %+v, scope is parent: %t, err: %v", pool, scope == parent, err)
	}
	putControl(t, parent, "memory.max", "6144")
	pool, scope, err = limitedMemory(65536, groups)
	if err != nil || scope != parent || pool.CapacityBytes != 6144 || pool.FreeBytes != 0 || pool.ReclaimableBytes != 0 {
		t.Fatalf("live parent shrink below current use: %+v, scope is parent: %t, err: %v", pool, scope == parent, err)
	}
	if err := os.Remove(filepath.Join(parent, "memory.current")); err != nil {
		t.Fatal(err)
	}
	if _, scope, err := limitedMemory(65536, groups); scope != parent || err == nil {
		t.Fatal("a finite limit without a usage reading must not use host availability")
	}
}

func TestCgroupCPUQuotaAndAffinity(t *testing.T) {
	parent, leaf := t.TempDir(), t.TempDir()
	groups := []string{leaf, parent}
	putControl(t, leaf, "cpu.max", "max 100000")
	putControl(t, parent, "cpu.max", "200000 100000")
	if cpu := limitedCPU(32, groups); cpu.cores != 2 || cpu.group != parent || cpu.room(cpu.cores) != 2 {
		t.Fatalf("parent quota: %+v", cpu)
	}
	if cpu := limitedCPU(1, groups); cpu.cores != 1 || cpu.group != "" {
		t.Fatalf("affinity tighter than quota: %+v", cpu)
	}
	putControl(t, parent, "cpu.max", "50000 100000")
	if cpu := limitedCPU(32, groups); cpu.cores != 1 || cpu.group != parent || cpu.room(cpu.cores) != .5 {
		t.Fatalf("fractional quota: %+v", cpu)
	}
	putControl(t, parent, "cpu.max", "max 100000")
	if cpu := limitedCPU(32, groups); cpu != (cpuSource{cores: 32}) {
		t.Fatalf("unlimited CPU: %+v", cpu)
	}
}

func TestCudaDevicePresence(t *testing.T) {
	node := filepath.Join(t.TempDir(), "nvidia0")
	if cudaDevicePresent(node, true, false) || !cudaDevicePresent(node, false, false) {
		t.Fatal("an isolated missing device should be omitted and a host device still diagnosed")
	}
	if err := os.Symlink(os.DevNull, node); err != nil {
		t.Fatal(err)
	}
	if !cudaDevicePresent(node, true, false) {
		t.Fatal("keep faults for a GPU that has a device node")
	}
}
