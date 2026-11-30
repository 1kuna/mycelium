package main

import (
	"strings"
	"testing"
)

func TestQueueDebugHelp(t *testing.T) {
	_, help, _ := captureUsageOutput(t, []string{"queue", "--help"})
	if !strings.Contains(help, "-debug-listen") || !strings.Contains(help, "disabled by default") {
		t.Fatal(help)
	}
}
