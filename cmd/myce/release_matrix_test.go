package main

import (
	"strings"
	"testing"
)

func TestReleaseBuildTargetsList(t *testing.T) {
	output := captureJoiningOutput(t, func() error { return releaseCommand([]string{"build-targets"}) })
	seen := map[string]bool{}
	for line := range strings.SplitSeq(strings.TrimSpace(output), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 || fields[2] != "0" && fields[2] != "1" {
			t.Fatal("invalid build target row")
		}
		key := fields[0] + "/" + fields[1]
		if seen[key] {
			t.Fatal("duplicate build target")
		}
		seen[key] = true
	}
	for _, key := range []string{"linux/amd64", "linux/arm64", "darwin/arm64"} {
		if !seen[key] {
			t.Fatal("missing required adapter", key)
		}
	}
	if !strings.Contains(output, "darwin arm64 1") {
		t.Fatal("Mac adapter lost native sensing build")
	}
}
