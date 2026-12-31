package probe

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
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
		file    string
		free    uint64
		restart bool
	}{
		{"memory.max", 0, false},
		{"memory.current", 0, false},
		{"memory.stat", 128 * mib, false},
		{"memory.min", 5 * gib, false},
		{"cpu.max", 5 * gib, false},
		{"cpuset.cpus.effective", 5 * gib, false},
		{"path gone", 8 * gib, false},
		{"path gone", 8 * gib, true},
	} {
		name := tc.file
		if tc.restart {
			name += " then worker restarted"
		}
		t.Run(name, func(t *testing.T) {
			leaf := t.TempDir()
			controls := map[string]string{
				"memory.max":            fmt.Sprint(8 * gib),
				"memory.current":        fmt.Sprint(8*gib - 128*mib),
				"memory.stat":           fmt.Sprintf("active_file %d\ninactive_file %d\nfile_dirty %d\nfile_writeback 0", 6*gib, gib, 128*mib),
				"memory.min":            fmt.Sprint(2 * gib),
				"cpu.max":               "300000 100000",
				"cpuset.cpus.effective": "0-1",
			}
			wantFree := uint64(5 * gib)
			if tc.file == "path gone" {
				controls["memory.current"] = "0"
				wantFree = 8 * gib
			}
			for name, value := range controls {
				writeControl(t, leaf, name, value)
			}
			var limits resourceLimits
			scope := runtime.JobScope{Groups: []string{leaf}, Unit: "fixture-jobs.service"}
			configured := func(unit string) map[string]string {
				if unit != scope.Unit {
					t.Fatalf("configured limit lookup for %q", unit)
				}
				if tc.restart {
					return controls
				}
				return nil
			}
			measure := func() resources { return limits.measure(host, 16, scope, true, configured) }
			before := measure()
			if before.ram.CapacityBytes != 8*gib || before.ram.FreeBytes != wantFree || before.cores != 2 || before.warning != "" {
				t.Fatalf("protected file cache or limits misread: %+v", before)
			}
			warning := tc.file
			if tc.file == "path gone" {
				if err := os.RemoveAll(leaf); err != nil {
					t.Fatal(err)
				}
				scope.UnitMissing = true
				scope.Note = "jobs cgroup unavailable"
				warning = scope.Note
				if tc.restart {
					limits = resourceLimits{}
				}
			} else if err := os.Remove(filepath.Join(leaf, tc.file)); err != nil {
				t.Fatal(err)
			}
			missing := measure()
			if missing.ram.CapacityBytes != before.ram.CapacityBytes || missing.ram.FreeBytes != tc.free ||
				missing.cores != before.cores || missing.quota != before.quota || !strings.Contains(missing.warning, warning) {
				t.Fatalf("missing cgroup data changed the offer incorrectly: before %+v, after %+v", before, missing)
			}
			if scope.UnitMissing {
				// The replacement unit can be in a new directory. Its fresh
				// readings supersede both remembered and configured limits.
				leaf = t.TempDir()
				scope.Groups[0] = leaf
				scope.UnitMissing, scope.Note = false, ""
				for name, value := range controls {
					writeControl(t, leaf, name, value)
				}
			} else {
				writeControl(t, leaf, tc.file, controls[tc.file])
			}
			if after := measure(); after != before {
				t.Fatalf("offer did not recover: before %+v, after %+v", before, after)
			}
		})
	}
}

func TestReadableCgroupParents(t *testing.T) {
	leaf, parent := t.TempDir(), t.TempDir()
	scope := runtime.JobScope{Groups: []string{leaf, parent}}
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
	r := limits.measure(host, 16, scope, true, nil)
	if r.ram.CapacityBytes != 8*gib || r.ram.FreeBytes != gib || r.cores != 0 || r.quota != .5 {
		t.Fatalf("parent's headroom and sub-core quota must apply: %+v", r)
	}
	host.FreeBytes, host.ReclaimableBytes = 256<<20, 0
	if free := limits.measure(host, 16, scope, true, nil).ram.FreeBytes; free != host.FreeBytes {
		t.Fatalf("host shortage was hidden: %d", free)
	}
	var unseen resourceLimits
	writeControl(t, leaf, "memory.max", "bad")
	writeControl(t, parent, "memory.max", "max")
	r = unseen.measure(host, 16, scope, true, nil)
	if r.ram != host || !strings.Contains(r.warning, "memory.max") {
		t.Fatalf("unseen limits should leave the host offer with a warning: %+v", r)
	}
}
