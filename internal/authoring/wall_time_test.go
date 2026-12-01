package authoring

import (
	"strings"
	"testing"
)

func TestWallTimeAdapterLowering(t *testing.T) {
	data := strings.Replace(testCPUAdapter, "    source:", "    wall_time: 10m\n    source:", 1)
	a, err := DecodeAdapter([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	p, _, err := SelectEntry(a, "")
	if err != nil || p.WallTime != "10m" {
		t.Fatal("adapter lost wall_time", p.WallTime, err)
	}
}
