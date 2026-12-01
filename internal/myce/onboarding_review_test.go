package myce

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestReviewProbeCommandsStripToken(t *testing.T) {
	t.Setenv("MYCE_TOKEN", "synthetic-test-secret")
	dir := t.TempDir()
	// Exercise the real prerequisite runner with an owned fake uv command.
	// Hardware probe commands remain guarded in tests.
	path := filepath.Join(dir, "uv")
	if err := os.WriteFile(path, []byte("#!/bin/sh\nif [ \"${MYCE_TOKEN+x}\" = x ]; then exit 9; fi\nprintf 'uv 0.8.22\\n'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	p := LocalMachineProbe()
	for _, override := range []bool{false, true} {
		var err error
		if override {
			_, err = p.CommandEnv(context.Background(), map[string]string{"MYCE_TOKEN": "must-not-pass"}, path)
		} else {
			_, err = p.Command(context.Background(), path, "--version")
		}
		if err != nil {
			t.Errorf("probe inherited token (override=%v): %v", override, err)
		}
	}
}
