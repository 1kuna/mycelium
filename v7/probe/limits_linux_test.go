package probe

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
	"mycelium/v7/room"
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

func TestCgroupHostReserve(t *testing.T) {
	const gib = 1 << 30
	for _, tc := range []struct {
		name                                   string
		cap, used, total, free, reserve, burst uint64
		ceiling, room                          uint64
		blocks                                 bool
	}{
		{"empty job group smaller than host reserve", 4, 0, 64, 40, 12, 0, 4, 4, false},
		{"container without reserve", 8, 1, 64, 40, 0, 0, 8, 7, false},
		{"host reserve binds before cgroup", 8, 1, 16, 13, 12, 0, 4, 1, false},
		{"interactive reserve binds on host", 8, 1, 16, 13, 2, 12, 4, 1, false},
		{"host at reserve", 4, 0, 64, 12, 12, 0, 4, 0, true},
		{"job group at cap", 4, 4, 64, 40, 12, 0, 4, 0, true},
		{"uncapped", 0, 0, 64, 40, 12, 0, 52, 28, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.cap != 0 {
				writeControl(t, dir, "memory.max", fmt.Sprint(tc.cap*gib))
				writeControl(t, dir, "memory.current", fmt.Sprint(tc.used*gib))
				writeControl(t, dir, "memory.stat", "inactive_file 0")
			}
			host := contract.Pool{Name: "ram", CapacityBytes: tc.total * gib, FreeBytes: tc.free * gib, ReserveBytes: tc.reserve * gib}
			var limits resourceLimits
			measured := limits.measure(host, 16, runtime.JobScope{Groups: []string{dir}}, true, nil)
			sample := (contract.Sample{Pools: []contract.Pool{measured.ram}}).WithInteractiveReserve(tc.burst)
			ram := sample.Pools[0]
			if tc.cap == 0 && ram != host {
				t.Fatalf("uncapped pool changed: %+v", ram)
			}
			machine := contract.MachineView{
				Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}}, RAMBytes: ram.CapacityBytes, LogicalCPUs: 16},
				Sample:    sample,
			}
			v := contract.Variant{Target: contract.ExecutionTarget{Platform: "cpu"}, MinHostBytes: gib}
			capacity, why := pour.StaticFit(&contract.JobView{Class: "production"}, &v, &machine)
			if why != "" || capacity != tc.ceiling*gib || sample.UsableRAM() != tc.room*gib || room.RAM(&machine, time.Time{}) != tc.room*gib || ram.BlocksStart() != tc.blocks {
				t.Fatalf("capacity=%d GiB, available=%d GiB, planner free=%d GiB, blocked=%t, static refusal=%q", capacity/gib, sample.UsableRAM()/gib, room.RAM(&machine, time.Time{})/gib, ram.BlocksStart(), why)
			}
		})
	}
}
