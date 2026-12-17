//go:build darwin

package env

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

func TestNativeInstallerRecoversAfterCancellationAndFailure(t *testing.T) {
	for _, scope := range []string{"shared", "private"} {
		t.Run(scope, func(t *testing.T) {
			testNativeInstallerRecovery(t, scope == "private")
		})
	}
}

func testNativeInstallerRecovery(t *testing.T, private bool) {
	t.Helper()
	state, control := t.TempDir(), t.TempDir()
	mode, ready := filepath.Join(control, "mode"), filepath.Join(control, "ready")
	mustWrite(t, mode, []byte("cancel"), 0600)
	req := contract.EnvRequest{Recipe: contract.EnvironmentRecipe{
		StagingEstimate: 1 << 20,
		Build: []string{"/bin/sh", "-ec", `
case "$(/bin/cat "$1")" in
cancel)
	echo pending > partial
	echo ready > "$2"
	exec /bin/sleep 300;;
fail)
	test ! -e partial
	echo failed > partial
	exit 23;;
success)
	test ! -e partial
	mkdir -p bin
	printf '#!/bin/sh\nprintf "42\\n"\n' > bin/fixture
	chmod +x bin/fixture;;
esac
`, "fixture", mode, ready},
	}}
	root := state
	if private {
		root = t.TempDir()
		req.PrivateRoot = root
	}
	dir := filepath.Join(root, envsDir, RecipeKey(req.Recipe))
	sw := &privateWrites{}
	checkDisk := func(releases int) {
		t.Helper()
		if sw.root != root || sw.bytes != req.Recipe.StagingEstimate || sw.releases != releases {
			t.Fatalf("admission root matched=%t bytes=%d releases=%d, want %d", sw.root == root, sw.bytes, sw.releases, releases)
		}
	}
	runner := runtime.New(runtime.Config{StateRoot: t.TempDir()})
	c := newCacheWithClock(state, sw, runner, contract.SystemClock{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := c.Prepare(ctx, req)
		done <- err
	}()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for !exists(ready) {
		select {
		case err := <-done:
			t.Fatalf("actual installer did not start: %v", err)
		case <-ctx.Done():
			t.Fatal("installer readiness did not arrive")
		case <-tick.C:
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) || exists(filepath.Join(dir, markerFile)) ||
		exists(filepath.Join(dir, stepFile)) {
		t.Fatalf("canceled subprocess left a publication or live receipt: %v", err)
	}
	checkDisk(1)
	mustWrite(t, mode, []byte("fail"), 0600)
	c = newCacheWithClock(state, sw, runner, contract.SystemClock{})
	_, err := c.Prepare(t.Context(), req)
	var failure *buildStepExit
	if !errors.As(err, &failure) || failure.exit.Code != 23 || exists(dir) {
		t.Fatalf("native installer failure did not clean its unpublished tree: %v", err)
	}
	checkDisk(2)
	mustWrite(t, mode, []byte("success"), 0600)
	c = newCacheWithClock(state, sw, runner, contract.SystemClock{})
	act, err := c.Prepare(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	checkDisk(3)
	defer c.Release(act.Key)
	out, err := exec.CommandContext(t.Context(), filepath.Join(act.Dir, "bin", "fixture")).Output()
	if err != nil || string(out) != "42\n" {
		t.Fatalf("rebuilt entry point: %q, %v", out, err)
	}
	if private {
		if len(c.Entries()) != 0 {
			t.Fatal("attempt-owned publication entered shared retention")
		}
	} else if err := c.Remove(t.Context(), act.Key); err == nil {
		t.Fatal("held publication was evicted")
	}
	if _, err := os.Stat(filepath.Join(act.Dir, "partial")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("canceled or failed output survived a rebuild: %v", err)
	}
}
