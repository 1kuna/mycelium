package probe

import (
	"math"
	"os/exec"
	"regexp"
	"strconv"
	"testing"
)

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
