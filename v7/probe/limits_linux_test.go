package probe

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func writeControl(t *testing.T, group, name, value string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(group, name), []byte(value+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestReadableCgroupMemoryLimits(t *testing.T) {
	leaf, parent := t.TempDir(), t.TempDir()
	groups := []string{leaf, parent}
	const gib = 1 << 30
	host := contract.Pool{CapacityBytes: 64 * gib, FreeBytes: 16 * gib, ReclaimableBytes: 2 * gib}
	writeControl(t, leaf, "memory.max", fmt.Sprint(8*gib))
	writeControl(t, leaf, "memory.current", fmt.Sprint(8*gib-(128<<20)))
	writeControl(t, leaf, "memory.stat", fmt.Sprintf("active_file %d\ninactive_file %d\nfile_dirty %d", 6*gib, gib, 128<<20))
	r := limitResources(host, 16, groups, "", true)
	if ram := r.ram; ram.CapacityBytes != 8*gib || ram.FreeBytes != 7*gib {
		t.Fatalf("clean file cache must leave room for jobs: %+v", ram)
	}
	writeControl(t, parent, "memory.max", fmt.Sprint(12*gib))
	writeControl(t, parent, "memory.current", fmt.Sprint(11*gib))
	writeControl(t, parent, "memory.stat", "inactive_file 0")
	if ram := limitResources(host, 16, groups, "", true).ram; ram.CapacityBytes != 8*gib || ram.FreeBytes != gib {
		t.Fatalf("parent headroom must still apply: %+v", ram)
	}
	host.FreeBytes, host.ReclaimableBytes = 256<<20, 0
	if free := limitResources(host, 16, groups, "", true).ram.FreeBytes; free != host.FreeBytes {
		t.Fatalf("host shortage was hidden: %d", free)
	}
	writeControl(t, leaf, "memory.max", "bad")
	writeControl(t, parent, "memory.max", "max")
	r = limitResources(host, 16, groups, "", true)
	if r.ram != host || !strings.Contains(r.warning, "memory.max") {
		t.Fatalf("failed read should leave the host offer with a warning: %+v", r)
	}
}

func TestReadableCgroupCPUQuota(t *testing.T) {
	leaf, parent := t.TempDir(), t.TempDir()
	groups := []string{leaf, parent}
	writeControl(t, leaf, "cpu.max", "200000 100000")
	writeControl(t, parent, "cpu.max", "50000 100000")
	r := limitResources(contract.Pool{}, 16, groups, "", false)
	if r.cores != 0 || r.quota != .5 || !strings.Contains(r.warning, "one-core") {
		t.Fatalf("sub-core parent quota: %+v", r)
	}
	writeControl(t, parent, "cpu.max", "bad")
	r = limitResources(contract.Pool{}, 16, groups, "", false)
	if r.cores != 2 || r.quota != 2 || !strings.Contains(r.warning, "cpu.max") {
		t.Fatalf("failed parent read must preserve the known leaf limit: %+v", r)
	}
	writeControl(t, parent, "cpu.max", "max 100000")
	writeControl(t, leaf, "cpuset.cpus.effective", "5")
	r = limitResources(contract.Pool{}, 16, groups, "", false)
	if r.cores != 1 {
		t.Fatalf("CPU set tighter than quota: %+v", r)
	}
}
