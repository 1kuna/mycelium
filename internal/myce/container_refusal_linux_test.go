package myce

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// #2597: direct container launches are refused, and a pressure stop learns
// "oom" only from attributable OOM evidence.
func TestNativeContainerRefusalAndOOMEvidence(t *testing.T) {
	t.Run("direct runtime launch is refused before start", func(t *testing.T) {
		q, _ := fixture(t)
		q.clock = RealClock{}
		dir := t.TempDir()
		runtime, marker := filepath.Join(dir, "docker"), filepath.Join(dir, "started")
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
	})
	t.Run("sidecar runtime launch is refused", func(t *testing.T) {
		if checkContainerCommands(RunSpec{Command: []string{"true"}, Sidecars: []NativeSidecar{{Command: []string{"podman", "run", "image"}}}}) == nil {
			t.Fatal("container sidecar went undetected")
		}
	})
	t.Run("plain job uses its own socket and cannot reach the runtime", testNativeContainerSocketIsolation)
	t.Run("plain job uses its own socket when user namespaces are denied", testNativeContainerNamespaceDenied)
	at, wrapperPeak := time.Unix(0, 0), 0.017
	for _, tc := range []struct {
		name, want string
		peak       *AttemptMemoryPeak
		reported   bool
	}{
		{name: "pressure without a peak", want: "unmeasured"},
		{name: "pressure with zero OOM events", want: "unmeasured", peak: &AttemptMemoryPeak{HostGB: &wrapperPeak, Events: &MemoryEventCounts{}}},
		{name: "worker-reported OOM", want: "oom", reported: true},
		{name: "attempt OOM kill", want: "oom", peak: &AttemptMemoryPeak{Events: &MemoryEventCounts{OOMKill: 1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, _ := fixture(t)
			j := &Job{Attempt: 1, Machine: "synthetic", Session: "session", StartedAt: &at, Reason: memoryPressureCause}
			q.recordAttemptMemory(j, Result{MemoryPeak: tc.peak, Interrupted: true, OutOfMemory: tc.reported})
			if len(j.MemoryAttempts) != 1 || j.MemoryAttempts[0].LearningReason != tc.want {
				t.Fatalf("got %+v, want %s", j.MemoryAttempts, tc.want)
			}
		})
	}
}

func init() {
	if len(os.Args) >= 3 && os.Args[1] == "_plain-unix-socket-test" {
		if err := checkPlainUnixSockets(os.Args[2], os.Args[3:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
}

func checkPlainUnixSockets(local string, runtimePaths []string) error {
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: local, Net: "unix"})
	if err != nil {
		return fmt.Errorf("bind job-local socket: %w", err)
	}
	defer listener.Close()
	conn, err := net.DialTimeout("unix", local, time.Second)
	if err != nil {
		return fmt.Errorf("connect to job-local socket: %w", err)
	}
	defer conn.Close()
	if err := listener.SetDeadline(time.Now().Add(time.Second)); err != nil {
		return err
	}
	peer, err := listener.AcceptUnix()
	if err != nil {
		return fmt.Errorf("accept job-local connection: %w", err)
	}
	peer.Close()
	if len(runtimePaths) == 0 {
		return nil
	}

	checkHidden := func() error {
		for _, path := range runtimePaths {
			conn, err := net.DialTimeout("unix", path, time.Second)
			if conn != nil {
				conn.Close()
			}
			if !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("runtime socket should be absent: %v", err)
			}
		}
		return nil
	}
	if err := checkHidden(); err != nil {
		return err
	}
	fmt.Println("local socket works, runtime socket is hidden")
	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		return err
	}
	return checkHidden()
}

func testNativeContainerNamespaceDenied(t *testing.T) {
	work, err := os.MkdirTemp("/tmp", "myce-plain-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(work); err != nil {
			t.Error(err)
		}
	})
	t.Setenv("HOME", work)
	bwrap := filepath.Join(work, "bwrap")
	if err := os.WriteFile(bwrap, []byte("#!/bin/sh\necho 'bwrap: loopback: Failed RTM_NEWADDR: Operation not permitted' >&2\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	run := filepath.Join(work, "run")
	if err := os.Mkdir(run, 0700); err != nil {
		t.Fatal(err)
	}
	runtimeSocket := filepath.Join(run, "docker.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: runtimeSocket, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	paths, err := accessibleContainerSocketPaths([]string{runtimeSocket})
	if err != nil || len(paths) != 1 {
		t.Fatalf("runtime socket discovery = %v, %v", paths, err)
	}
	if probeNativeContainerNamespace(bwrap) {
		t.Fatal("namespace probe accepted a launcher denied by host policy")
	}
	isolation := nativeContainerSocketIsolation{paths: paths}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", `exec "$@"`, "myce-member-test",
		executable, "_plain-unix-socket-test", filepath.Join(work, "job.sock"))
	cmd.Dir = work
	cmd.Env = environmentList(jobBaseEnvironment())
	worker := Worker{SecretRoot: run}
	if err := worker.protectPlainNativePayload(cmd, work, work, nil, isolation); err != nil {
		t.Fatal(err)
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("plain job did not run: %v: %s", err, out)
	}

	q, _ := fixture(t)
	m := machine("container-socket-worker", "cpu")
	m.Capabilities = isolation.reportCapability(m.Capabilities)
	check(t, q, m, nil)
	status, err := q.HostMaintenanceStatus(hostID(&m))
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Findings) != 1 ||
		!strings.Contains(status.Findings[0], "container runtime reachable from jobs; namespace isolation unavailable") ||
		!strings.Contains(status.Findings[0], "AppArmor") ||
		!strings.Contains(status.Findings[0], "remove the worker account's access to the runtime socket") {
		t.Fatalf("missing host health finding or operator fixes: %v", status.Findings)
	}
	m.Capabilities = (nativeContainerSocketIsolation{}).reportCapability(nil)
	check(t, q, m, nil)
	status, err = q.HostMaintenanceStatus(hostID(&m))
	if err != nil || len(status.Findings) != 0 {
		t.Fatalf("finding persisted without a reachable runtime socket: %v, %v", status.Findings, err)
	}
}

func testNativeContainerSocketIsolation(t *testing.T) {
	bwrap, err := exec.LookPath("bwrap")
	if err != nil {
		t.Skip("bubblewrap is unavailable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if !probeNativeContainerNamespace(bwrap) {
		t.Skip("container socket mount namespace unavailable")
	}

	// Use a short parent: managed TMPDIR may exceed the Unix sun_path limit.
	dir, err := os.MkdirTemp("/tmp", "myce-runtime-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	runtimeDir, work := filepath.Join(dir, "run"), filepath.Join(dir, "work")
	for _, path := range []string{runtimeDir, work} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	socket := filepath.Join(runtimeDir, "docker.sock")
	alias := filepath.Join(dir, "docker.sock")
	if err := os.Symlink(socket, alias); err != nil {
		t.Fatal(err)
	}
	listen := func() *net.UnixListener {
		listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { listener.Close() })
		control, err := net.DialTimeout("unix", alias, time.Second)
		if err != nil {
			t.Fatalf("host runtime fixture is unreachable: %v", err)
		}
		control.Close()
		return listener
	}
	listener := listen()
	paths, err := accessibleContainerSocketPaths([]string{socket, alias})
	if err != nil || len(paths) != 2 {
		t.Fatalf("runtime socket discovery including alias = %v, %v", paths, err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	payload := []string{"/bin/sh", "-c", `"$@"; exit $?`, "sh", executable, "_plain-unix-socket-test", filepath.Join(work, "job.sock"), socket, alias}
	args, err := nativePolicyFileArgs(nativeLinuxPolicy{Plain: true, Namespace: true}, payload, work)
	if err != nil {
		t.Fatal(err)
	}
	isolation := nativeContainerSocketIsolation{paths: paths, bwrap: bwrap}
	args, err = isolation.wrapPayload(args, work)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Dir = work
	cmd.Env = environmentList(jobBaseEnvironment())
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// Always reap the launcher, including when the old behavior breaks startup.
	defer func() {
		cancel()
		_ = cmd.Wait()
	}()
	if got, err := bufio.NewReader(stdout).ReadString('\n'); err != nil || got != "local socket works, runtime socket is hidden\n" {
		waitErr := cmd.Wait()
		t.Fatalf("payload readiness %q: %v (wait: %v): %s", got, err, waitErr, stderr.String())
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	listen() // Recreate the same socket path while the job is running.
	if _, err := fmt.Fprintln(stdin, "continue"); err != nil {
		t.Fatal(err)
	}
	stdin.Close()
	if err := cmd.Wait(); err != nil {
		t.Fatalf("runtime socket after restart: %v: %s", err, stderr.String())
	}
}
