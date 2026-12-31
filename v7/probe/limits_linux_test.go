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

func TestCgroupReadRecovery(t *testing.T) {
	const gib = 1 << 30
	const mib = 1 << 20
	host := contract.Pool{CapacityBytes: 64 * gib, FreeBytes: 16 * gib, ReclaimableBytes: 2 * gib}
	for _, tc := range []struct {
		file string
		free uint64
	}{
		{"memory.max", 0},
		{"memory.current", 0},
		{"memory.stat", 128 * mib},
		{"memory.min", 5 * gib},
		{"cpu.max", 5 * gib},
		{"cpuset.cpus.effective", 5 * gib},
	} {
		t.Run(tc.file, func(t *testing.T) {
			leaf := t.TempDir()
			controls := map[string]string{
				"memory.max":            fmt.Sprint(8 * gib),
				"memory.current":        fmt.Sprint(8*gib - 128*mib),
				"memory.stat":           fmt.Sprintf("active_file %d\ninactive_file %d\nfile_dirty %d\nfile_writeback 0", 6*gib, gib, 128*mib),
				"memory.min":            fmt.Sprint(2 * gib),
				"cpu.max":               "300000 100000",
				"cpuset.cpus.effective": "0-1",
			}
			for name, value := range controls {
				writeControl(t, leaf, name, value)
			}
			var limits resourceLimits
			measure := func() resources { return limits.measure(host, 16, []string{leaf}, "", true) }
			before := measure()
			if before.ram.CapacityBytes != 8*gib || before.ram.FreeBytes != 5*gib || before.cores != 2 || before.warning != "" {
				t.Fatalf("protected file cache or limits misread: %+v", before)
			}
			if err := os.Remove(filepath.Join(leaf, tc.file)); err != nil {
				t.Fatal(err)
			}
			missing := measure()
			if missing.ram.CapacityBytes != before.ram.CapacityBytes || missing.ram.FreeBytes != tc.free ||
				missing.cores != before.cores || missing.quota != before.quota || !strings.Contains(missing.warning, tc.file) {
				t.Fatalf("missing file changed the offer incorrectly: before %+v, after %+v", before, missing)
			}
			writeControl(t, leaf, tc.file, controls[tc.file])
			if after := measure(); after != before {
				t.Fatalf("offer did not recover: before %+v, after %+v", before, after)
			}
		})
	}
}

func TestReadableCgroupParents(t *testing.T) {
	leaf, parent := t.TempDir(), t.TempDir()
	groups := []string{leaf, parent}
	const gib = 1 << 30
	host := contract.Pool{CapacityBytes: 64 * gib, FreeBytes: 16 * gib, ReclaimableBytes: 2 * gib}
	writeControl(t, leaf, "memory.max", fmt.Sprint(8*gib))
	writeControl(t, leaf, "memory.current", fmt.Sprint(gib))
	writeControl(t, leaf, "memory.stat", "inactive_file 0")
	writeControl(t, parent, "memory.max", fmt.Sprint(12*gib))
	writeControl(t, parent, "memory.current", fmt.Sprint(11*gib))
	writeControl(t, parent, "memory.stat", "inactive_file 0")
	writeControl(t, parent, "cpu.max", "50000 100000")
	var limits resourceLimits
	r := limits.measure(host, 16, groups, "", true)
	if r.ram.CapacityBytes != 8*gib || r.ram.FreeBytes != gib || r.cores != 0 || r.quota != .5 {
		t.Fatalf("parent's headroom and sub-core quota must apply: %+v", r)
	}
	host.FreeBytes, host.ReclaimableBytes = 256<<20, 0
	if free := limits.measure(host, 16, groups, "", true).ram.FreeBytes; free != host.FreeBytes {
		t.Fatalf("host shortage was hidden: %d", free)
	}
	var unseen resourceLimits
	writeControl(t, leaf, "memory.max", "bad")
	writeControl(t, parent, "memory.max", "max")
	r = unseen.measure(host, 16, groups, "", true)
	if r.ram != host || !strings.Contains(r.warning, "memory.max") {
		t.Fatalf("unseen limits should leave the host offer with a warning: %+v", r)
	}
}
