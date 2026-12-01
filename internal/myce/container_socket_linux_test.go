package myce

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestWorkerRefusesContainerCommandBeforeLaunch(t *testing.T) {
	q, _ := fixture(t)
	q.clock = RealClock{}
	dir := t.TempDir()
	runtime := filepath.Join(dir, "docker")
	marker := filepath.Join(dir, "started")
	if err := os.WriteFile(runtime, []byte("#!/bin/sh\ntouch \"$1\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	s := cpuSpec(1, 1)
	s.Run.Command = []string{"sh", "-ec", `exec "docker" "$1"`, "sh", marker}
	s.Run.Env = map[string]string{"PATH": dir + ":/usr/bin:/bin"}
	j := submit(t, q, s)
	workerFixture(t, q)
	await(t, func() bool { return job(t, q, j.ID).State == "failed" })
	got := job(t, q, j.ID)
	if got.Attempt != 1 || got.StartedAt != nil || got.ExecutionCause == nil ||
		got.ExecutionCause.Class != jobContainerEscape || !strings.Contains(got.Reason, nativeContainerGuidance) {
		t.Fatalf("missing terminal refusal: %+v", got)
	}
	if got.ExecutionEvidence == nil || got.ExecutionEvidence.Main != executionNotStarted {
		t.Fatalf("missing prelaunch execution evidence: %+v", got.ExecutionEvidence)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("fake runtime executed or stat failed: %v", err)
	}
}

func TestContainerSidecarRefusal(t *testing.T) {
	if err := checkContainerCommands(RunSpec{Command: []string{"true"}, Sidecars: []NativeSidecar{
		{Command: []string{"podman", "run", "image"}},
	}}); err == nil {
		t.Fatal("container sidecar went undetected")
	}
}

func init() {
	if len(os.Args) == 4 && os.Args[1] == "_fake-container-runtime-client" {
		if err := testConnectRuntimeSocket(os.Args[2], os.Args[3] == "true"); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
}

func testConnectRuntimeSocket(path string, guarded bool) error {
	conn, err := net.DialTimeout("unix", path, time.Second)
	if conn != nil {
		conn.Close()
	}
	if !guarded {
		return err
	}
	if !errors.Is(err, unix.EPERM) {
		return fmt.Errorf("expected inherited container socket denial, got %v", err)
	}
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("native socketpair unavailable: %w", err)
	}
	unix.Close(pair[0])
	unix.Close(pair[1])
	tcp, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("native TCP unavailable: %w", err)
	}
	unix.Close(tcp)
	return nil
}

func TestNativeContainerSocketGuard(t *testing.T) {
	// Managed test jobs can inherit a TMPDIR longer than Unix sun_path.
	dir, err := os.MkdirTemp("/tmp", "myce-runtime-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	path := filepath.Join(dir, "docker.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if !accessibleRuntimeSocket(path) {
		t.Fatal("fake runtime socket was not detected")
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, guarded := range []bool{false, true} {
		// Go connects through the Unix socket directly from a grandchild. No
		// runtime executable, command string or long-running CLI identifies it.
		payload := []string{"/bin/sh", "-c", `"$@"; exit $?`, "sh", executable, "_fake-container-runtime-client", path, strconv.FormatBool(guarded)}
		args, err := nativePolicyArgs(nativeLinuxPolicy{Plain: true, GuardContainerSockets: guarded}, payload)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		out, err := exec.CommandContext(ctx, args[0], args[1:]...).CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("guarded=%t: %v\n%s", guarded, err, out)
		}
	}
	if err := listener.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	control, err := listener.Accept()
	if err != nil {
		t.Fatalf("missing unguarded connection: %v", err)
	}
	control.Close()
}
