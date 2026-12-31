package probe

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const cgroupGiB = 1 << 30

func writeControl(t *testing.T, group, name, value string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(group, name), []byte(value+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestCgroupReadRecovery(t *testing.T) {
	root := t.TempDir()
	controls := map[string]string{
		"memory.max":            fmt.Sprint(8 * cgroupGiB),
		"memory.current":        fmt.Sprint(2 * cgroupGiB),
		"cpu.max":               "200000 100000",
		"cpu.weight":            "100",
		"cpuset.cpus.effective": "0-1",
		"cpuset.cpus":           "0-1",
	}
	for name, value := range controls {
		writeControl(t, root, name, value)
	}
	read := func() resources { return measureLimits(16, root, "", root, nil) }
	want := resources{capacity: 8 * cgroupGiB, free: 6 * cgroupGiB, limited: true, cores: 2, quota: 2}
	if before := read(); before != want {
		t.Fatalf("got %+v, want %+v", before, want)
	}
	for _, file := range []string{"memory.max", "memory.current", "cpu.max", "cpuset.cpus.effective"} {
		t.Run(file, func(t *testing.T) {
			if err := os.Remove(filepath.Join(root, file)); err != nil {
				t.Fatal(err)
			}
			reason := file
			if file == "memory.current" {
				reason = "memory.max"
			}
			if failed := read(); !strings.Contains(failed.warning, reason) {
				t.Fatalf("lost reading was not reported: %+v", failed)
			}
			writeControl(t, root, file, controls[file])
			if recovered := read(); recovered != want {
				t.Fatalf("got %+v after recovery, want %+v", recovered, want)
			}
		})
	}
}

func TestCgroupLiveParent(t *testing.T) {
	root := t.TempDir()
	group := filepath.Join(root, "jobs")
	if err := os.Mkdir(group, 0700); err != nil {
		t.Fatal(err)
	}
	writeControl(t, group, "memory.max", fmt.Sprint(8*cgroupGiB))
	writeControl(t, group, "memory.current", "0")
	writeControl(t, group, "cpu.max", "200000 100000")
	read := func() resources { return measureLimits(16, group, "", root, nil) }
	if got := read(); got.capacity != 8*cgroupGiB || got.free != 8*cgroupGiB || got.cores != 2 {
		t.Fatalf("initial offer: %+v", got)
	}
	writeControl(t, root, "memory.max", fmt.Sprint(6*cgroupGiB))
	writeControl(t, root, "memory.current", fmt.Sprint(cgroupGiB))
	writeControl(t, root, "cpu.max", "100000 100000")
	if got := read(); got.capacity != 6*cgroupGiB || got.free != 5*cgroupGiB || got.cores != 1 || got.warning != "" {
		t.Fatalf("changed parent offer: %+v", got)
	}
}

func TestCgroupAbsentUnitReadsSettingsAgain(t *testing.T) {
	root := t.TempDir()
	unit := "fixture-jobs.service"
	n := 0
	read := func() resources {
		return measureLimits(16, filepath.Join(root, unit), unit, root, func(name string) map[string]string {
			if name != unit {
				t.Fatalf("looked up %q, want %q", name, unit)
			}
			n++
			switch n {
			case 1:
				return nil
			case 2:
				return map[string]string{"memory.max": fmt.Sprint(4 * cgroupGiB), "cpu.max": "100000 100000"}
			default:
				return map[string]string{"memory.max": fmt.Sprint(8 * cgroupGiB), "cpu.max": "200000 100000"}
			}
		})
	}
	if failed := read(); failed.warning == "" {
		t.Fatalf("lookup failed without a hold: %+v", failed)
	}
	if got := read(); got.capacity != 4*cgroupGiB || got.free != 4*cgroupGiB || got.cores != 1 || got.warning != "" {
		t.Fatalf("lookup recovery: %+v", got)
	}
	if got := read(); got.capacity != 8*cgroupGiB || got.free != 8*cgroupGiB || got.cores != 2 || got.warning != "" {
		t.Fatalf("changed settings: %+v", got)
	}
}
