//go:build darwin

package env

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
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

func TestGoCachePreparation(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{true: "offline-failure", false: "warm"}[fail], func(t *testing.T) {
			c, run, _ := newCache(t)
			r := contract.EnvironmentRecipe{Backend: "pixi", Key: "installed", LockFile: "pixi.lock"}
			req := contract.EnvRequest{Recipe: r}
			old := marker{Key: r.Key, Backend: r.Backend, PixiBuildVersion: pixiBuildVersion, Variables: map[string]string{"GOROOT": "go", "PIXI_PROJECT_NAME": "tools"}}
			dir := c.envDir(r.Key)
			old.Variables["GOROOT"] = filepath.Join(dir, ".pixi", "envs", "default")
			data, _ := json.Marshal(old)
			mustWrite(t, filepath.Join(dir, markerFile), data, 0600)
			tool := filepath.Join(dir, ".pixi", "envs", "default", "bin", "go")
			body := `#!/bin/sh
set -eu
test "$*" = "build -trimpath std"
test "$GOPROXY" = off
test "$GO111MODULE" = off
test "$GOTOOLCHAIN" = local
test -z "$(ls -A)"
test "$(command -v go)" = "$GOROOT/bin/go"
mkdir "$GOCACHE"
echo std > "$GOCACHE/entry"
`
			if fail {
				body += "exit 23\n"
			}
			mustWrite(t, tool, []byte(body), 0755)
			if old.currentBuild() || !c.Hold(r.Key) {
				t.Fatal("cannot recover running job's old environment")
			}
			before, err := os.Stat(tool)
			if err != nil {
				t.Fatal(err)
			}
			ready := func() bool { return slices.Contains(c.Ready(contract.Inventory{}), r.Key) }
			req.BuildRunning = func(running bool) {
				if running && ready() {
					t.Fatal("advertised the environment during preparation")
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if _, err := c.acquire(ctx, r, req, io.Discard); err != nil {
				t.Fatal(err)
			}
			c.Release(r.Key)
			if after, err := os.Stat(tool); err != nil || !os.SameFile(before, after) {
				t.Fatal("replaced the running job's compiler")
			}
			if !ready() {
				t.Fatal("environment still unavailable after preparation")
			}
			m, err := readMarker(dir)
			if err != nil || !m.matches(r) || !exists(tool) || m.PixiBuildVersion != old.PixiBuildVersion {
				t.Fatalf("lost usable install: %v", err)
			}
			seed := filepath.Join(dir, localfs.GoCacheSeed)
			if fail {
				if exists(seed) || exists(seed+".sum") {
					t.Fatal("published a partial seed")
				}
			} else if b, err := os.ReadFile(seed + ".sum"); err != nil || len(b) == 0 || localfs.GoCacheSum(seed) != string(b) || m.Bytes < treeBytes(seed)+uint64(len(body)) {
				t.Fatalf("incomplete or unaccounted seed: %v", err)
			}
			// An older worker ignores the added JSON field and accepts the same
			// Pixi installation. Returning to this worker must not rebuild it.
			if !m.installed() {
				t.Fatal("rollback rejected the Pixi install")
			}
			if _, err := c.acquire(ctx, r, req, io.Discard); err != nil {
				t.Fatal(err)
			}
			c.Release(r.Key)
			if steps := run.started(); len(steps) != 1 || steps[0].Isolation != "sandboxed" || steps[0].Network {
				t.Fatalf("expected one offline sandboxed build, saw %d", len(steps))
			}
			if err := c.Remove(ctx, r.Key); err == nil {
				t.Fatal("evicted the toolchain while the old job was using it")
			}
			c.Release(r.Key) // the old job outlived both acquisitions
			if err := c.Remove(ctx, r.Key); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Fatalf("eviction left the toolchain and cache at %s: %v", dir, err)
			}
		})
	}
}
