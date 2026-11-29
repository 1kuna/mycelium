package main

import (
	"strings"
	"testing"
)

func TestMembershipHelp(t *testing.T) {
	for _, tc := range []struct {
		args   []string
		wanted []string
		absent []string
	}{
		{[]string{"join"}, []string{"queue", "gpu", "state-dir"}, []string{"db", "listen", "file-store", "now", "dry-run", "curve-max-concurrency"}},
		{[]string{"leave"}, []string{"config", "name", "now", "queue"}, []string{"db", "gpu", "listen", "state-dir", "dry-run"}},
		{[]string{"install", "worker"}, []string{"config", "nas", "dry-run", "gpu"}, []string{"now", "curve-max-concurrency", "db", "file-store", "listen"}},
		{[]string{"install", "queue"}, []string{"config", "nas", "dry-run", "db"}, []string{"gpu", "device", "now"}},
		{[]string{"uninstall"}, []string{"config", "dry-run", "root"}, []string{"gpu", "nas", "queue", "db", "now"}},
	} {
		_, output, _ := captureUsageOutput(t, append(tc.args, "--help"))
		helpFlags := map[string]bool{}
		for _, line := range strings.Split(output, "\n") {
			if fields := strings.Fields(line); len(fields) > 0 && strings.HasPrefix(fields[0], "-") && !strings.HasPrefix(fields[0], "--") {
				helpFlags[strings.TrimPrefix(fields[0], "-")] = true
			}
		}
		for _, name := range tc.wanted {
			if !helpFlags[name] {
				t.Errorf("%v omits --%s", tc.args, name)
			}
		}
		for _, name := range append(tc.absent, detectedMachineFlags...) {
			if helpFlags[name] {
				t.Errorf("%v advertises --%s", tc.args, name)
			}
		}
	}
}
