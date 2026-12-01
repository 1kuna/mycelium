package myce

import (
	"os"
	"path/filepath"
	"testing"
)

func binaryRecipe(t *testing.T, platform string) EnvironmentRecipe {
	t.Helper()
	p := filepath.Join(t.TempDir(), "gpu-task")
	if e := os.WriteFile(p, []byte("#!/bin/sh\necho environment-command\n"), 0700); e != nil {
		t.Fatal(e)
	}
	r, e := snapshotEnvironment(EnvironmentRecipe{Binary: p}, platform)
	if e != nil {
		t.Fatal(e)
	}
	return r
}
