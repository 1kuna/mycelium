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
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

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
