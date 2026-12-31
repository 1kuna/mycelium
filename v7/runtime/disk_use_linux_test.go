package runtime

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestDiskUseCountsPhysicalDisksOnce(t *testing.T) {
	stat := "259:0 rbytes=100 wbytes=200 rios=3 wios=4 dbytes=9 dios=1\n" +
		"7:1 rbytes=100 wbytes=200 rios=3 wios=4 dbytes=0 dios=0\n" + // the loop image on that disk
		"8:0 \n8:16 rbytes=1 wbytes=2 rios=1 wios=1 dbytes=0 dios=0 cost.usage=5\n"
	got := diskUse(stat, func(dev string) bool { return dev != "7:1" })
	if want := (contract.DiskUse{ReadBytes: 101, WriteBytes: 202, Reads: 4, Writes: 5}); *got != want {
		t.Fatalf("got %+v, want %+v", *got, want)
	}
}

func TestAttemptUsageWithMemoryLimit(t *testing.T) {
	devices, _ := filepath.Glob("/sys/dev/block/*/device")
	var stat string
	wantDisk := contract.DiskUse{StallSeconds: 0.125}
	if len(devices) > 0 {
		stat = filepath.Base(filepath.Dir(devices[0])) + " rbytes=8192 wbytes=16384 rios=2 wios=4\n"
		wantDisk.ReadBytes, wantDisk.WriteBytes, wantDisk.Reads, wantDisk.Writes = 8192, 16384, 2, 4
	}
	for _, test := range []struct {
		name  string
		limit uint64
		probe bool
	}{
		{name: "uncapped"},
		{name: "memory limit", limit: 1 << 30},
		{name: "RAM probe", limit: 1 << 30, probe: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			attempt := t.TempDir()
			// A real cgroup creates this writable control file on mkdir.
			if err := os.WriteFile(filepath.Join(attempt, "memory.oom.group"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			group := &cgroupGroup{path: attempt, probe: test.probe}
			if err := group.configure(test.limit); err != nil {
				t.Fatal(err)
			}
			write := func(dir, name, data string) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			// The limit leaf receives memory delegation. The attempt owns the
			// I/O controller and accounts for all I/O from the subtree.
			write(attempt, "io.stat", stat)
			write(attempt, "io.pressure", "some total=125000\n")
			write(attempt, "cpu.pressure", "some total=24000\nfull total=18000\n")
			write(group.path, "memory.stat", "anon 7\nshmem 11\nkernel 13\n")
			write(group.path, "cpu.stat", "usage_usec 250000\n")
			write(group.path, "cpu.pressure", "some total=24000\nfull total=18000\n")

			got, err := group.usage()
			if err != nil {
				t.Fatal(err)
			}
			if got.disk == nil || *got.disk != wantDisk {
				t.Errorf("disk = %+v, want %+v", got.disk, wantDisk)
			}
			if got.waited != 18*time.Millisecond || got.pressed != 24*time.Millisecond {
				t.Errorf("CPU pressure some/full = %s/%s, want 24ms/18ms", got.pressed, got.waited)
			}
			if got.ram != 31 || got.cpu != 0.25 {
				t.Errorf("RAM/CPU = %d/%g, want 31/0.25", got.ram, got.cpu)
			}
		})
	}
}
