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

func TestDarwinPlainJobIdentity(t *testing.T) {
	if !darwinPlainJobs() {
		t.Skip("requires the administrator-provisioned macOS job helper")
	}
	credential := filepath.Join(t.TempDir(), "fixture-credential")
	if err := os.WriteFile(credential, []byte("test only"), 0600); err != nil {
		t.Fatal(err)
	}
	s := spec(t, `
set -eu
test -z "${MYCE_TOKEN+x}"
if /bin/cat "$CREDENTIAL_PROBE" >/dev/null 2>&1; then exit 10; fi
/usr/bin/sandbox-exec -p '(version 1)(allow default)' /usr/bin/true
/bin/ps -o pid= -p "$$" | /usr/bin/awk -v p="$$" '$1 == p { found=1 } END { exit !found }'
/usr/bin/top -l 1 -pid "$$" -stats pid,command | /usr/bin/awk -v p="$$" '$1 == p { found=1 } END { exit !found }'
/usr/bin/perl -MPOSIX=setsid -e '
my $child = fork();
defined $child or die "fork";
if (!$child) { setsid() >= 0 or die "setsid"; sleep 3; exit 1; }
for (1..200) {
    select undef, undef, undef, 0.01;
    if (kill 0, -$child) {
        kill 15, -$child or die "signal group";
        waitpid($child, 0);
        exit (($? & 127) == 15 ? 0 : 1);
    }
}

waitpid($child, 0);
die "group not found";
'
/usr/bin/perl -MPOSIX=setsid -e '
my $parent = fork();
defined $parent or die "fork";
if (!$parent) {
    setsid() >= 0 or die "setsid";
    my $child = fork();
    defined $child or die "fork";
    exit 0 if $child;
    open my $pid, ">", "pids" or die $!;
    print $pid "$$\n";
    close $pid or die $!;
    sleep 30;
}
waitpid($parent, 0);
'
while [ ! -s pids ]; do /bin/sleep 0.02; done
while [ ! -f finish ]; do /bin/sleep 0.02; done
`)
	s.PlainPayload = true
	s.Env["CREDENTIAL_PROBE"] = credential
	var logs logBuf
	s.Logs = &logs
	proc := start(t, New(Config{Installed: true, Hide: []string{credential}}), s)
	pidFile := filepath.Join(s.Dirs.Work, "pids")
	done := proc.Done()
	for deadline := time.Now().Add(10 * time.Second); len(readPids(t, pidFile)) == 0; time.Sleep(20 * time.Millisecond) {
		select {
		case e := <-done:
			t.Fatalf("job exited before detaching a child: %+v\n%s", e, logs.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("detached child did not start\n%s", logs.String())
		}
	}
	pid := readPids(t, pidFile)[0]
	if reading, err := proc.Reading(); err != nil || reading.Footprint["ram"] == 0 {
		t.Fatalf("plain job memory reading %+v: %v", reading, err)
	}
	if err := proc.Freeze(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "detached child stopped", func() bool {
		info, err := shortInfo(pid)
		return err == nil && info.Status == 4
	})
	if err := proc.Thaw(false); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s.Dirs.Work, "finish"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if e := waitExitOf(t, proc, 15*time.Second); e.Code != 0 {
		t.Fatalf("plain job exit %+v\n%s", e, logs.String())
	}
	if alive(pid) {
		t.Fatalf("detached child %d was not cleaned up", pid)
	}
}

func TestDarwinPlainJobAdoptAfterWorkerRestart(t *testing.T) {
	if !darwinPlainJobs() {
		t.Skip("requires the administrator-provisioned macOS job helper")
	}
	testAdoptAfterWorkerRestart(t, true)
}
