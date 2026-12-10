package runtime

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestLegacyQualificationSupervisorDirectory(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "/bin/cat")
	cmd.Dir = root
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	marker := func(int) (bool, bool) { return false, true }
	pending := checkLegacyProcess(pid, root, marker)
	stdin.Close()
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if pending == nil || checkLegacyProcess(pid, root, marker) != nil {
		t.Fatal("the old supervisor's working directory did not retain custody until exit")
	}
}

func TestPublicImageReadOnlyInPlainJobs(t *testing.T) {
	state := t.TempDir()
	images := filepath.Join(state, "cache", "environments", "public", "envs-v2")
	image := filepath.Join(images, "fixture")
	if err := os.MkdirAll(image, 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(image, "package")
	if err := os.WriteFile(file, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	runner := New(Config{StateRoot: state, Hide: []string{state}, PublicImages: images})
	for _, mode := range []string{"plain", "apfs-clone"} {
		t.Run(mode, func(t *testing.T) {
			var logs logBuf
			s := spec(t, `
set -eu
test "$(cat "$IMAGE_FILE")" = original
if (printf shared > "$IMAGE_FILE"); then exit 51; fi
if [ -n "${VIRTUAL_ENV:-}" ]; then
    test "$(cat "$VIRTUAL_ENV/package")" = original
    printf private > "$VIRTUAL_ENV/package"
    test "$(cat "$VIRTUAL_ENV/package")" = private
fi
`)
			s.Env["IMAGE_FILE"], s.Logs = file, &logs
			if mode == "apfs-clone" {
				if err := os.MkdirAll(s.Dirs.Scratch, 0700); err != nil {
					t.Fatal(err)
				}
				view := filepath.Join(s.Dirs.Scratch, "environment-view")
				if err := unix.Clonefile(image, view, 0); err != nil {
					t.Fatal(err)
				}
				s.Env["VIRTUAL_ENV"] = view
			}
			if exit := waitExitOf(t, start(t, runner, s), 5*time.Second); exit.Code != 0 {
				t.Fatalf("write to the published image was not refused: %+v\n%s", exit, logs.String())
			}
		})
		if err := os.WriteFile(file, []byte("original"), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDarwinSeatbeltDoesNotNest(t *testing.T) {
	probe := []string{sandboxExec, "-p", "(version 1)(allow default)", "/usr/bin/true"}
	cmd := exec.Command(probe[0], probe[1:]...)
	cmd.Env = []string{}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Seatbelt probe outside the runner: %v\n%s", err, out)
	}

	for _, isolation := range []string{"", "unsandboxed", "sandboxed", "ci"} {
		name := isolation
		if name == "" {
			name = "default"
		}
		t.Run(name, func(t *testing.T) {
			var logs logBuf
			s := spec(t, "")
			s.Command, s.Isolation, s.Logs = probe, isolation, &logs
			e := waitExitOf(t, start(t, New(Config{}), s), 20*time.Second)
			if e.Code != 71 || e.Cause != nil || !strings.Contains(logs.String(), "sandbox_apply: Operation not permitted") {
				t.Fatalf("expected payload's second profile to be refused, got exit %+v\n%s", e, logs.String())
			}
		})
	}
}
