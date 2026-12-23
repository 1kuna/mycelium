package env

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

func TestProjectImageFallbackIsPrivateFromPlainSibling(t *testing.T) {
	state := t.TempDir()
	cacheRoot := filepath.Join(state, "cache", "environments")
	projectCache := ProjectWheelCache(cacheRoot)
	run := runtime.New(runtime.Config{
		StateRoot: state, PublicImages: PublicImageRoot(cacheRoot), PrivateWheelCache: projectCache,
	}).(*runtime.Runner)
	if !run.ProtectsWheelImages() {
		t.Skip("requires the native boundary for project wheel images")
	}
	c := newCacheAt(projectCache, nil, nil, contract.SystemClock{})
	c.cloneTree = func(context.Context, string, string) string { return "" }
	key := strings.Repeat("a", 64)
	image := c.envDir(key)
	mustWrite(t, filepath.Join(image, markerFile), []byte(`{"key":"`+key+`","isolated_build":true,"image_build_version":2,"wheel_records_checked":true}`), 0600)
	mustWrite(t, filepath.Join(image, "package"), []byte("project package"), 0600)
	mustWrite(t, filepath.Join(image, "venv", "pyvenv.cfg"), []byte("home = "+image+"\n"), 0600)
	mustWrite(t, filepath.Join(image, "venv", "bin", "python"), []byte("fixture"), 0700)
	view := filepath.Join(state, "attempts", "owner", "scratch", "environment-views", "main")
	act, err := c.prepareImage(t.Context(), contract.EnvRequest{
		Recipe:    contract.EnvironmentRecipe{Key: key, ImageKey: key, LockFile: "pylock.toml", WheelProject: "fixture"},
		CacheOnly: true, ViewRoot: view,
		ImageCopyRoot: filepath.Join(projectCache, contract.ImageCopiesDir, "owner"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Release(act.Key)
	if len(act.ImageCopies) != 1 || act.ImageCopies[0] != act.Dir {
		t.Fatalf("expected a protected launch copy, got %+v", act)
	}
	start := func(t *testing.T, job, isolation string, copies []string, command ...string) (contract.Process, *bytes.Buffer) {
		t.Helper()
		root := filepath.Join(state, "attempts", job)
		logs := &bytes.Buffer{}
		p, err := run.Start(t.Context(), contract.ProcessSpec{
			Ref: contract.AttemptRef{Job: job}, Dirs: contract.AttemptDirs{
				Root: root, Work: root, Tmp: filepath.Join(root, "tmp"), Scratch: filepath.Join(root, "scratch"),
			},
			PlainPayload: true, Isolation: isolation, Network: true, Logs: logs,
			ImageCopies: copies, Command: append([]string{"/bin/sh", "-ec"}, command...),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Kill() })
		return p, logs
	}
	wait := func(t *testing.T, p contract.Process, logs *bytes.Buffer) {
		t.Helper()
		select {
		case exit := <-p.Done():
			if exit.Code != 0 {
				t.Fatalf("unexpected payload exit %d: %s", exit.Code, logs.String())
			}
		case <-time.After(10 * time.Second):
			t.Fatal("payload did not exit")
		}
	}
	original, copy := filepath.Join(image, "package"), filepath.Join(act.Dir, "package")
	for _, isolation := range []string{"unsandboxed", "sandboxed"} {
		t.Run(isolation, func(t *testing.T) {
			job := "owner-" + isolation
			root := filepath.Join(state, "attempts", job)
			owner, ownerLogs := start(t, job, isolation, act.ImageCopies, `
				test "$(cat "$1")" = 'project package'
				test ! -r "$2"
				printf 'owner write\n' > "$1"
				touch ready
				while [ ! -f done ]; do sleep 0.05; done
			`, job, copy, original)
			sibling, siblingLogs := start(t, "sibling-"+isolation, "unsandboxed", nil, `
				for try in $(seq 1 100); do
					test ! -f "$3" || break
					sleep 0.05
				done
				test -f "$3"
				touch "$4"
				test ! -r "$1" && test ! -w "$1" || exit 11
				test ! -r "$2" && test ! -w "$2" || exit 12
			`, "sibling", original, copy, filepath.Join(root, "ready"), filepath.Join(root, "done"))
			wait(t, sibling, siblingLogs)
			wait(t, owner, ownerLogs)
			if payload, err := os.ReadFile(original); err != nil || string(payload) != "project package" {
				t.Fatalf("retained image changed: %q, %v", payload, err)
			}
			mustWrite(t, copy, []byte("project package"), 0600)
		})
	}
}
