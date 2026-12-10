package runtime

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestEnvironmentOverlayInsideAttemptMountNamespace(t *testing.T) {
	for _, isolation := range []string{"unsandboxed", "sandboxed"} {
		t.Run(isolation, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			image := filepath.Join(home, "cache", "image")
			if err := os.MkdirAll(image, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(image, "package"), []byte("original\n"), 0600); err != nil {
				t.Fatal(err)
			}
			hidden := filepath.Join(home, "cache", "sentinel")
			if err := os.WriteFile(hidden, []byte("hidden sentinel"), 0600); err != nil {
				t.Fatal(err)
			}
			s := spec(t, `
set -eu
test "$(cat "$IMAGE/package")" = original
test -z "$(cat "$HIDDEN" 2>/dev/null || true)"
test "$(grep '^CapEff:' /proc/self/status | tr -cd '0-9')" = 0000000000000000
printf 'modified\n' > "$IMAGE/package"
printf 'new\n' > "$IMAGE/new"
if [ "$ISOLATION" = unsandboxed ]; then printf 'ordinary write\n' > "$OUTSIDE"; fi
`)
			s.Isolation, s.ReadRoots = isolation, []string{image}
			s.Env["IMAGE"], s.Env["HIDDEN"], s.Env["ISOLATION"] = image, hidden, isolation
			outside := filepath.Join(home, "outside")
			s.Env["OUTSIDE"] = outside
			logs := &logBuf{}
			s.Logs = logs
			r := New(Config{Hide: []string{filepath.Dir(image)}}).(*Runner)
			for _, name := range []string{"first", "second"} {
				overlay := &contract.EnvironmentOverlay{Image: image, Root: filepath.Join(s.Dirs.Scratch, name)}
				s.EnvOverlay = overlay
				t.Cleanup(func() { _ = os.Chmod(filepath.Join(overlay.Root, "work", "work"), 0700) })
				if !r.PrepareOverlay(t.Context(), *s.EnvOverlay, isolation) {
					if name == "second" {
						t.Fatal("the first overlay prevented a second view of the same lower")
					}
					t.Skip("this host cannot mount an environment overlay with bubblewrap")
				}
				p := start(t, r, s)
				if exit := waitExitOf(t, p, 5*time.Second); exit.Code != 0 {
					t.Fatalf("overlay launch: %+v\n%s", exit, logs.String())
				}
				if b, err := os.ReadFile(filepath.Join(image, "package")); err != nil || string(b) != "original\n" {
					t.Fatalf("lower package was modified: %q, %v", b, err)
				}
				if _, err := os.Stat(filepath.Join(image, "new")); !os.IsNotExist(err) {
					t.Fatalf("new file reached the lower image: %v", err)
				}
				if b, err := os.ReadFile(filepath.Join(s.EnvOverlay.Root, "upper", "package")); err != nil || string(b) != "modified\n" {
					t.Fatalf("write did not reach the attempt upper: %q, %v", b, err)
				}
				if isolation == "unsandboxed" {
					if b, err := os.ReadFile(outside); err != nil || string(b) != "ordinary write\n" {
						t.Fatalf("plain job lost ordinary write access: %q, %v", b, err)
					}
				}
			}
		})
	}
}
