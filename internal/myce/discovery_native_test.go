package myce

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestDiscoveryCommandCancellationAndCredentialIsolation(t *testing.T) {
	t.Setenv("MYCE_TOKEN", "private-token")
	script := filepath.Join(t.TempDir(), "discovery-command")
	if err := os.WriteFile(script, []byte("#!/bin/sh\n[ -z \"$MYCE_TOKEN\" ] || exit 9\n[ \"$LC_ALL\" = C ] || exit 8\nprintf 'ready\\n'\nexec sleep 30\n"), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), testWaitTimeout)
	defer cancel()
	ready := false
	err := runDiscoveryCommand(ctx, script, nil, func(line string) {
		if line == "ready" {
			ready = true
			cancel()
		}
	})
	if err != nil || !ready {
		t.Fatal(err, ready)
	}
	if err = runDiscoveryCommand(context.Background(), "/does-not-exist", nil, func(string) {}); err == nil {
		t.Fatal("missing native tool hidden")
	}
}
