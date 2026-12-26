package probe

import (
	"testing"
	"time"
)

func TestDroppableCacheIsWhatADropGivesBack(t *testing.T) {
	// 40 GiB of cache: 9 mapped, 1 waiting to be written.
	m := map[string]uint64{"Cached": 45, "Shmem": 5, "Active(file)": 10, "Inactive(file)": 30, "Mapped": 9, "Dirty": 1, "Writeback": 0}
	if n, measured := cleanCache(m); !measured || n != 30 {
		t.Fatalf("%d, want 30", n)
	}
	now := time.Now()
	var k keptCache
	if n := k.outOf(30, now); n != 30 {
		t.Errorf("%d before any drop, want all 30", n)
	}
	k.set(12, now) // a drop left 12 it had promised
	for _, step := range []struct {
		clean, want uint64
		after       time.Duration
	}{{12, 0, 0}, {20, 8, time.Minute}, {5, 0, time.Minute}, {20, 15, time.Minute}, {20, 20, keptFor + time.Second}} {
		if n := k.outOf(step.clean, now.Add(step.after)); n != step.want {
			t.Errorf("%d of %d clean count %s after the drop, want %d", n, step.clean, step.after, step.want)
		}
	}
}
