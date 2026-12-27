package probe

import (
	"errors"
	"math"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// What a program takes shows in the next reading, however soon that comes.
// Asked this often, host_statistics64 repeats an old answer in most rounds.
func TestAvailableMemoryIsNeverAnOldReading(t *testing.T) {
	const size, rounds = 256 << 20, 12
	seen := 0
	for range rounds {
		before, err := hostMemory()
		if err != nil {
			t.Fatal(err)
		}
		held, err := unix.Mmap(-1, 0, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < size; i += 4096 {
			held[i] = 1
		}
		after, err := hostMemory()
		if err := errors.Join(err, unix.Munmap(held)); err != nil {
			t.Fatal(err)
		}
		if after.FreeBytes+size/2 < before.FreeBytes { // other programs move it too
			seen++
		}
	}
	if seen < rounds*3/4 {
		t.Fatalf("%d of %d readings showed the 256 MiB just taken", seen, rounds)
	}
}

// Available memory is free pages plus the file cache. Free plus inactive pages
// counted idle application memory as available and active file cache as used.
func TestAvailableMemoryIsFreePlusFileCache(t *testing.T) {
	count := func(out []byte, label string) uint64 {
		m := regexp.MustCompile(label + `\D+(\d+)`).FindSubmatch(out)
		if m == nil {
			t.Fatalf("vm_stat has no %q:\n%s", label, out)
		}
		n, _ := strconv.ParseUint(string(m[1]), 10, 64)
		return n
	}
	// Other programs allocate between the two readings, so bracket one with
	// the other and keep the closest of a few.
	best := math.Inf(1)
	var limit float64
	for range 10 {
		before, err := hostMemory()
		if err != nil {
			t.Fatal(err)
		}
		out, err := exec.Command("/usr/bin/vm_stat").Output()
		if err != nil {
			t.Fatal(err)
		}
		after, err := hostMemory()
		if err != nil {
			t.Fatal(err)
		}
		want := float64((count(out, "Pages free:") + count(out, "File-backed pages:")) * count(out, "page size of"))
		best = min(best, math.Abs((float64(before.FreeBytes)+float64(after.FreeBytes))/2-want))
		limit = float64(before.CapacityBytes) / 256
	}
	if best > limit {
		t.Fatalf("available memory is %.0f bytes from vm_stat's free plus file-backed pages", best)
	}
}

// The power callback holds only the descriptor, so a collection between
// registration and the first notification must leave it usable.
func TestSleepNoticePipeSurvivesGC(t *testing.T) {
	notices := make(chan struct{}, 1)
	var fd int
	reader := listenForSleep(notices, func(writeFD uintptr) bool {
		fd = int(writeFD)
		return true
	})
	if reader == nil {
		t.Fatal("could not open sleep notification pipe")
	}
	defer reader.Close()
	runtime.GC()
	runtime.GC()
	if _, err := unix.Write(fd, []byte{'s'}); err != nil {
		t.Fatalf("power callback cannot write its notification: %v", err)
	}
	select {
	case <-notices:
	case <-time.After(time.Second):
		t.Fatal("notification did not reach the watcher")
	}
}

func TestMetalInventoryRejectsMissingDeviceReading(t *testing.T) {
	for _, body := range []string{
		`{}`,
		`{"SPDisplaysDataType":null}`,
		`{"SPDisplaysDataType":[null]}`,
		`{"SPDisplaysDataType":[{}]}`,
		`{"SPDisplaysDataType":[{"sppci_bus":"spdisplays_builtin","sppci_model":"test GPU"}]}`,
		`{"SPDisplaysDataType":[{"spdisplays_mtlgpufamilysupport":"metal","sppci_model":"test GPU"}]}`,
		`{"SPDisplaysDataType":[{"sppci_bus":false,"spdisplays_mtlgpufamilysupport":"metal"}]}`,
		`{"SPDisplaysDataType":[{"sppci_bus":"spdisplays_builtin","spdisplays_mtlgpufamilysupport":false}]}`,
	} {
		if got, err := readMetalDevices([]byte(body), 16<<30, "test"); err == nil {
			t.Errorf("incomplete profiler result %s was accepted as inventory: %+v", body, got)
		}
	}
	if got, err := readMetalDevices([]byte(`{"SPDisplaysDataType":[]}`), 16<<30, "test"); err != nil || len(got) != 0 {
		t.Fatalf("valid profiler result with no displays: %+v, %v", got, err)
	}
	const complete = `{"SPDisplaysDataType":[{"sppci_bus":"spdisplays_builtin","spdisplays_mtlgpufamilysupport":"metal","sppci_model":"test GPU","sppci_cores":"8"}]}`
	got, err := readMetalDevices([]byte(complete), 16<<30, "test")
	if err != nil || len(got) != 1 || got[0].ID != "metal:0" || !got[0].Unified || got[0].MemoryBytes != 16<<30 {
		t.Fatalf("complete profiler result: %+v, %v", got, err)
	}
}
