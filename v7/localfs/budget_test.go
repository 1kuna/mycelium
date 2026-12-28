package localfs

import (
	goruntime "runtime"
	"testing"
)

func TestDiskFloor(t *testing.T) {
	for _, c := range []struct{ total, want uint64 }{
		{1 << 40, 50e9},       // large volume: 50 GB
		{100 << 30, 25 << 30}, // total/4
		{512 << 20, 256 << 20},
		{8 << 40, 8 << 40 / 100}, // total/100 beats 50 GB
	} {
		if goruntime.GOOS == "darwin" {
			c.want = max(c.want, 50e9)
		}
		if got := DiskFloor(c.total); got != c.want {
			t.Errorf("Floor(%d) = %d, want %d", c.total, got, c.want)
		}
	}
}
