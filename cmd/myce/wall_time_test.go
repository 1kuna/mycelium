package main

import (
	"strings"
	"testing"

	"mycelium/internal/authoring"
)

func TestWallTimeAdapterLowering(t *testing.T) {
	data := strings.Replace(cpuAdapterYAML("source"), "    source:", "    wall_time: 10m\n    source:", 1)
	a, err := authoring.DecodeAdapter([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	p, _, err := authoring.SelectEntry(a, "")
	if err != nil || p.WallTime != "10m" {
		t.Fatal("adapter lost wall_time", p.WallTime, err)
	}
}
