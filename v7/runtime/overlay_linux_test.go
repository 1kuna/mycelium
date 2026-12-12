package runtime

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestOverlayProbeUsesDisposableWorkDirectories(t *testing.T) {
	root := t.TempDir()
	tool := filepath.Join(t.TempDir(), "bwrap")
	script := `#!/bin/sh
set -eu
while [ "$1" != -- ]; do shift; done
shift
test "$3" = overlay-probe
test "$5" != "$PWD"
test -d "$5/upper"
/bin/mkdir -p "$5/work/work/incompat/volatile"
/bin/chmod 000 "$5/work/work/incompat/volatile" "$5/work/work/incompat" "$5/work/work"
`
	if err := os.WriteFile(tool, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	r := &Runner{exe: "/bin/true", host: linuxHost{enforcer: "bwrap", tool: tool}}
	r.once.Do(func() {})
	view := contract.EnvironmentOverlay{Image: t.TempDir(), Root: root}
	for range 2 {
		if !r.PrepareOverlay(t.Context(), view, "unsandboxed") {
			t.Fatal("overlay proof did not use its disposable mount")
		}
		entries, err := os.ReadDir(root)
		if err != nil || len(entries) != 2 || entries[0].Name() != "upper" || entries[1].Name() != "work" {
			t.Fatalf("probe left files in the attempt view: %v, %v", entries, err)
		}
	}
}

func TestEnvironmentOverlayInsideAttemptMountNamespace(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is required for the rename syscall check")
	}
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
			if err := os.WriteFile(filepath.Join(image, "renameme"), []byte("rename payload"), 0600); err != nil {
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
for capability in CapEff CapPrm CapInh CapBnd CapAmb; do
	test "$(awk -v c="$capability:" '$1 == c { print $2 }' /proc/self/status)" = 0000000000000000
done
test "$(awk '$1 == "NoNewPrivs:" { print $2 }' /proc/self/status)" = 1
ln "$IMAGE/package" "$IMAGE/hardlink"
printf 'modified\n' > "$IMAGE/hardlink"
test "$(cat "$IMAGE/package")" = modified
python3 -c 'import os; root=os.environ["IMAGE"]; os.rename(root+"/renameme", root+"/renamed")'
test ! -e "$IMAGE/renameme"
test "$(cat "$IMAGE/renamed")" = 'rename payload'
printf 'new\n' > "$IMAGE/new"
if [ "$ISOLATION" = unsandboxed ]; then printf 'ordinary write\n' > "$OUTSIDE"; fi
`)
			s.Isolation, s.ReadRoots = isolation, []string{image}
			s.Env["IMAGE"], s.Env["HIDDEN"], s.Env["ISOLATION"] = image, hidden, isolation
			outside := filepath.Join(home, "outside")
			s.Env["OUTSIDE"] = outside
			logs := &logBuf{}
			s.Logs = logs
			r := New(Config{Hide: []string{filepath.Dir(image)}, PublicImages: filepath.Dir(image)}).(*Runner)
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
				for _, name := range []string{"new", "renamed", "hardlink"} {
					if _, err := os.Stat(filepath.Join(image, name)); !os.IsNotExist(err) {
						t.Fatalf("%s reached the lower image: %v", name, err)
					}
				}
				if b, err := os.ReadFile(filepath.Join(image, "renameme")); err != nil || string(b) != "rename payload" {
					t.Fatalf("rename affected the lower file: %q, %v", b, err)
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

func TestEnvironmentOverlayTeardownAfterWorkerRestart(t *testing.T) {
	for _, stop := range []string{"cancel", "supervisor-crash"} {
		t.Run(stop, func(t *testing.T) {
			image := t.TempDir()
			lower := filepath.Join(image, "package")
			if err := os.WriteFile(lower, []byte("lower"), 0600); err != nil {
				t.Fatal(err)
			}
			s := spec(t, `
set -eu
test "$(cat "$IMAGE/package")" = lower
printf upper > "$IMAGE/package"
touch ready
trap 'exit 9' TERM
while true; do sleep 0.05; done
`)
			s.Env["IMAGE"] = image
			view := &contract.EnvironmentOverlay{Image: image, Root: filepath.Join(s.Dirs.Scratch, "environment-view")}
			s.EnvOverlay = view
			r := New(Config{}).(*Runner)
			t.Cleanup(func() { _ = os.Chmod(filepath.Join(view.Root, "work", "work"), 0700) })
			if !r.PrepareOverlay(t.Context(), *view, s.Isolation) {
				t.Skip("this host cannot mount an environment overlay with bubblewrap")
			}
			data, err := json.Marshal(s)
			if err != nil {
				t.Fatal(err)
			}
			self, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), self)
			cmd.Env = append(os.Environ(), "RUNTIME_TEST_ROLE=worker", "RUNTIME_TEST_SPEC="+string(data))
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("worker: %v", err)
			}
			var custody contract.Custody
			if err := json.Unmarshal(out, &custody); err != nil {
				t.Fatal(err)
			}
			proc, err := r.Adopt(context.Background(), custody, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = proc.Kill() })
			waitFor(t, "attempt running in overlay", func() bool {
				_, err := os.Stat(filepath.Join(s.Dirs.Work, "ready"))
				return err == nil
			})
			if b, err := os.ReadFile(lower); err != nil || string(b) != "lower" {
				t.Fatalf("lower while overlay was live: %q, %v", b, err)
			}
			if stop == "cancel" {
				if err := proc.Terminate(); err != nil {
					t.Fatal(err)
				}
				if e := waitExitOf(t, proc, 10*time.Second); e.Code != 9 {
					t.Fatalf("cancel exit: %+v", e)
				}
			} else {
				if err := syscall.Kill(custody.Leader, syscall.SIGKILL); err != nil {
					t.Fatal(err)
				}
				if e := waitExitOf(t, proc, 10*time.Second); !lostExit(e) {
					t.Fatalf("crashed supervisor exit: %+v", e)
				}
			}
			if !r.Exited(custody) || !r.PrepareOverlay(t.Context(), *view, s.Isolation) {
				t.Fatal("the stopped attempt retained runtime custody or its overlay")
			}
			if b, err := os.ReadFile(lower); err != nil || string(b) != "lower" {
				t.Fatalf("teardown changed lower: %q, %v", b, err)
			}
		})
	}
}

func TestProjectWheelOverlayMasksCacheBeforeBindingSelectedImage(t *testing.T) {
	cache := t.TempDir()
	image := filepath.Join(cache, "images", "selected")
	if err := os.MkdirAll(image, 0700); err != nil {
		t.Fatal(err)
	}
	s := spec(t, "true")
	s.EnvOverlay = &contract.EnvironmentOverlay{Image: image, Root: filepath.Join(s.Dirs.Scratch, "environment-view")}
	for _, isolation := range []string{"unsandboxed", "sandboxed"} {
		s.Isolation = isolation
		p, err := buildPlan(s, Config{PrivateWheelCache: cache}, "/bin/sh", func(bool) bool { return false })
		if err != nil {
			t.Fatal(err)
		}
		p.Policy.Tool, p.Policy.Enforcer = "bwrap", "bwrap"
		args, err := confineArgv(p, []string{"/bin/true"})
		if err != nil {
			t.Fatal(err)
		}
		hide := slices.IndexFunc(args, func(arg string) bool { return arg == "--tmpfs" })
		bind := slices.IndexFunc(args, func(arg string) bool { return arg == "--ro-bind" })
		if hide < 0 || hide+1 >= len(args) || args[hide+1] != canonical(cache) ||
			bind <= hide || bind+2 >= len(args) || args[bind+1] != canonical(image) || args[bind+2] != canonical(image) {
			t.Fatalf("%s exposed the wrong cache directories: %v", isolation, args)
		}
	}
}

func TestLegacySupervisorOverlayInvocation(t *testing.T) {
	image := t.TempDir()
	view := contract.EnvironmentOverlay{Image: image, Root: t.TempDir()}
	r := New(Config{}).(*Runner)
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(view.Root, "work", "work"), 0700) })
	if !r.PrepareOverlay(t.Context(), view, "unsandboxed") {
		t.Skip("this host cannot mount an environment overlay with bubblewrap")
	}
	h := r.host.(linuxHost)
	// An in-flight supervisor from the previous release can exec the new
	// helper at the installed binary path with this single-view argv.
	cmd := exec.CommandContext(t.Context(), h.tool, "--die-with-parent", "--unshare-user",
		"--dev-bind", "/", "/", "--ro-bind", image, image, "--cap-add", "CAP_SYS_ADMIN",
		"--cap-add", "CAP_DAC_OVERRIDE", "--cap-add", "CAP_FOWNER", "--cap-add", "CAP_SETPCAP",
		"--", r.exe, childArg, "overlay", image, view.Root, "/bin/sh", "-ec", "echo upgraded")
	out, err := cmd.CombinedOutput()
	if err != nil || string(out) != "upgraded\n" {
		t.Fatalf("legacy supervisor lost its launch during upgrade: %v, %s", err, out)
	}
}
