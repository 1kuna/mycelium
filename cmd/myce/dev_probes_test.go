package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mycelium/internal/cli"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/internal/myce"
)

func TestDevStandaloneSmoke(t *testing.T) {
	for _, backend := range []string{"fake", "cpu"} {
		t.Run(backend, func(t *testing.T) { devStandaloneSmoke(t, backend) })
	}
}
func devStandaloneSmoke(t *testing.T, backend string) {
	root := t.TempDir()
	binary := os.Getenv("MYCE_DEV_SMOKE_BINARY")
	if binary == "" {
		binary = devTestBinary(t)
	}
	binary, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const token = "standalone-smoke-fixture"
	// Neither the child nor its jobs can see ambient MYCE_* values or user config.
	// Fresh services and integration clients need not have /usr/sbin in PATH.
	env := []string{"PATH=/usr/bin:/bin", "HOME=" + root, "TMPDIR=" + root, "MYCE_TOKEN=" + token}
	t.Setenv("MYCE_TOKEN", token)
	// Exercise enrollment, command effects and release without waiting for the default heartbeat cadence.
	cmd := exec.CommandContext(ctx, binary, "dev", "--heartbeat", "50ms", "--environment-cache-bytes", "1073741824", "--listen", "127.0.0.1:0", "--db", filepath.Join(root, "state", "queue.db"), "--checkpoints", filepath.Join(root, "checkpoints"), "--host-id", "smoke-host", "--file-store", filepath.Join(root, "files"), "--workers", "1", "--gpu", backend, "--fake-memory-gb", "8")
	cmd.Dir, cmd.Env = root, env
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = time.Second
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(root, "stderr"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	// Run after the owned child has joined, while TempDir still exists.
	t.Cleanup(func() {
		if t.Failed() {
			data, err := os.ReadFile(log.Name())
			t.Log(sanitizeSmokeEvidence(fmt.Sprintf("dev stderr (read error=%v):\n%s", err, data), root, token))
		}
	})
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	var client myce.Client
	// Registered before any assertion: even a failing readiness/effect check must
	// fence and join this exact child. No host service manager is invoked.
	defer func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("owned dev exit: %v", err)
			}
		case <-ctx.Done():
			_ = cmd.Process.Kill()
			<-done
			t.Error("smoke teardown exceeded total 30s budget")
		}
		if ctx.Err() != nil {
			t.Error("smoke total deadline expired")
		}
		if cmd.ProcessState == nil || !cmd.ProcessState.Exited() {
			t.Error("owned child not joined")
		}
		if client.URL != "" {
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", strings.TrimPrefix(client.URL, "http://"))
			if err == nil {
				conn.Close()
				t.Error("dev listener survived child exit")
			}
		}
	}()
	endpoint := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			parts := strings.Fields(scanner.Text())
			if len(parts) >= 3 && parts[0] == "Mycelium" && parts[1] == "dev:" {
				select {
				case endpoint <- parts[2]:
				default:
				}
			}
		}
	}()
	select {
	case url := <-endpoint:
		client = myce.Client{URL: url, Token: token, HTTP: &http.Client{Timeout: time.Second}}
	case <-ctx.Done():
		t.Fatal("startup deadline")
	}
	waitFor := func(condition func() bool) {
		t.Helper()
		for !condition() {
			if err := waitPause(ctx, 10*time.Millisecond); err != nil {
				t.Fatal("smoke effect deadline", err)
			}
		}
	}
	// A per-request timeout is an unavailable observation, not a command
	// failure. Keep observing within the unchanged total fixture deadline;
	// authentication, decoding and other unexpected errors still fail at once.
	readReady := func(err error) bool {
		t.Helper()
		if errors.Is(err, context.DeadlineExceeded) {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		return true
	}
	waitFor(func() bool {
		var s myce.Snapshot
		if !readReady(client.Call(ctx, "GET", "/api/status?view=snapshot", nil, &s)) {
			return false
		}
		for _, m := range s.Machines {
			if m.ID == "fake-1" && !m.Gone && !m.Leaving {
				return true
			}
		}
		return false
	})
	status := exec.CommandContext(ctx, binary, "status", "--json", "--queue", client.URL)
	status.Dir, status.Env = root, env
	data, err := status.Output()
	if err != nil {
		t.Fatal("dev status CLI:", err)
	}
	var compact myce.CompactStatus
	if err := json.Unmarshal(data, &compact); err != nil {
		t.Fatal(err)
	}
	if row := compact.QueueRuntime; row == nil || row.State != "unmanaged" || row.Session != "" || row.Failure != "" || row.AgeSeconds != nil {
		t.Fatalf("dev queue runtime row = %+v", row)
	}
	// The menu-bar app opens the status page at this queue address; a dev
	// session has no installed worker, so no local host is named.
	if local := compact.Local; local == nil || local.Queue != strings.TrimRight(client.URL, "/") || local.Host != "" {
		t.Fatalf("dev status local = %+v", local)
	}
	unauthorized := client
	unauthorized.Token = "wrong-fixture-token"
	var apiError *myce.HTTPError
	if err := unauthorized.Call(ctx, "GET", "/api/status", nil, nil); !errors.As(err, &apiError) || apiError.Status != 401 {
		t.Fatal("readiness was not authenticated", err)
	}
	// Regression #480: the real dev API/runner must accept an OS-only target
	// for both CPU commands and fake accelerator inventory.
	spec := myce.Spec{Name: "smoke-os-only", Project: "probe", Priority: "experiment", RequireTarget: true, Portable: true,
		Targets: []myce.ExecutionTarget{{OS: runtime.GOOS}}}
	spec.Needs.MemoryGB = 1
	if backend == "cpu" {
		spec.Needs.CPUCores = 1
	} else {
		spec.Needs.Platform.Any = true
	}
	// Success/release permits immediate attempt-scratch collection. Keep
	// the command-effect observation in this fixture's own durable root.
	marker := filepath.Join(root, "command-effect")
	spec.Run.Command = []string{"sh", "-c", `test -z "$MYCE_TOKEN" || exit 99; printf done > "$1"`, "sh", marker}
	var job myce.Job
	if err := client.Call(ctx, "POST", "/api/jobs", spec, &job); err != nil {
		t.Fatal(err)
	}
	waitFor(func() bool {
		var s myce.Snapshot
		if !readReady(client.Call(ctx, "GET", "/api/status?detail=full", nil, &s)) {
			return false
		}
		for _, j := range s.Jobs {
			if j.ID == job.ID {
				if j.State == "failed" {
					var logs []myce.Log
					logErr := client.Call(ctx, "GET", "/api/jobs/"+j.ID+"/logs", nil, &logs)
					evidence := fmt.Sprintf("smoke command failed: job=%s attempt=%d machine=%s session=%s reason=%q execution_cause=%+v cleanup_cause=%+v history=%+v\njob logs (error=%v):\n%+v",
						j.ID, j.Attempt, j.Machine, j.Session, j.Reason, j.ExecutionCause, j.CleanupCause, j.AttemptHistory, logErr, logs)
					t.Fatal(sanitizeSmokeEvidence(evidence, root, token))
				}
				return j.State == "succeeded" && j.ReleaseConfirmed
			}
		}
		return false
	})
	if effect, err := os.ReadFile(marker); err != nil || string(effect) != "done" {
		t.Fatal("short command effect missing", err)
	}
	maintenanceSpec := spec
	if backend == "cpu" {
		proveDevPauseYield(t, ctx, binary, client, root, env)

	}
	var maintenance myce.HostMaintenanceStatus
	expected := time.Date(2030, 1, 2, 15, 0, 0, 0, time.UTC)
	host := func(args ...string) ([]byte, error) {
		cmd := exec.CommandContext(ctx, binary, append(append([]string{"host"}, args...), "--queue", client.URL)...)
		cmd.Dir, cmd.Env = root, env
		return cmd.CombinedOutput()
	}
	if out, err := host("drain", "smoke-host"); err == nil || !strings.Contains(string(out), "host_control_removed") || !strings.Contains(string(out), "myce host off") {
		t.Fatalf("removed host drain: %v %s", err, out)
	}
	if out, err := host("off", "smoke-host", "--reason", "scheduled service", "--expected-return", expected.Format(time.RFC3339)); err != nil {
		t.Fatalf("host off: %v %s", err, out)
	}
	waitFor(func() bool {
		return readReady(client.Call(ctx, "GET", "/api/hosts/smoke-host/maintenance", nil, &maintenance)) && maintenance.Quiescent
	})
	maintenanceSpec.Name = "smoke-maintenance-hold"
	var held myce.Job
	if err := client.Call(ctx, "POST", "/api/jobs", maintenanceSpec, &held); err != nil {
		t.Fatal(err)
	}
	waitFor(func() bool {
		current, err := client.GetJob(ctx, held.ID)
		if !readReady(err) || current.State != "queued" || current.Hold == nil {
			return false
		}
		h := current.Hold
		return h.Kind == "needs_owner" && current.DiagnosticCode == "host_maintenance" && h.Owner == "operator" &&
			strings.Contains(h.Reason, "scheduled service") && strings.Contains(h.Reason, expected.Format(time.RFC3339))
	})
	if out, err := host("on", "smoke-host"); err != nil {
		t.Fatalf("host on: %v %s", err, out)
	}
	for _, action := range []string{"off", "on"} {
		if out, err := host(action, "smoke-host", "--device="); err == nil || !strings.Contains(string(out), "--device needs a device") {
			t.Fatalf("empty --device on host %s: %v %s", action, err, out)
		}
	}
	// The previous release's menu-bar app: Not now and Lend again keep working.
	if out, err := host("drain", "smoke-host", "--reason", myce.MenuBarNotNowReason); err != nil || json.Unmarshal(out, &maintenance) != nil || maintenance.Policy.Mode != "drained" || maintenance.Policy.Reason != myce.MenuBarNotNowReason {
		t.Fatalf("previous menu Not now: %v %s", err, out)
	}
	if out, err := host("resume", "smoke-host"); err != nil || json.Unmarshal(out, &maintenance) != nil || maintenance.Policy.Mode != "enabled" {
		t.Fatalf("previous menu Lend again: %v %s", err, out)
	}
	if backend == "fake" {
		// One card off and on through the same switch.
		for _, action := range []string{"off", "on"} {
			out, err := host(action, "smoke-host", "--device", "0")
			var device myce.HostMaintenanceStatus
			if err == nil {
				err = json.Unmarshal(out, &device)
			}
			if err != nil || len(device.DeviceMaintenance) != 1 || device.DeviceMaintenance[0].Disabled != (action == "off") {
				t.Fatalf("host %s --device: %v %s", action, err, out)
			}
		}
	}
	waitFor(func() bool {
		current, err := client.GetJob(ctx, held.ID)
		if !readReady(err) {
			return false
		}
		if current.State == "failed" {
			t.Fatal(sanitizeSmokeEvidence("resumed job failed: "+current.Reason, root, token))
		}
		return current.State == "succeeded" && current.Hold == nil && current.ReleaseConfirmed
	})
	if backend == "fake" {
		proveDevJoiningWorkerReconnect(t, ctx, root, env, client)
	}
	t.Log("PASS: standalone binary, authenticated API, command effect/exact release, consumer maintenance hold and resume; child and listener joined")
}

// Evidence comes only from this isolated fixture, but redact its credential and
// temporary root even if a failing child accidentally writes them to stderr.
func sanitizeSmokeEvidence(text, root, token string) string {
	return strings.NewReplacer(token, "[fixture token]", root, "[fixture root]").Replace(text)
}

// The subprocess runs the real join command with fixture hardware inventory
// and Bonjour discovery. The TLS front forwards requests to the dev queue.
func TestDevJoiningWorkerFixture(t *testing.T) {
	if os.Getenv("MYCE_TEST_DEV_JOINING_WORKER") != "1" {
		return
	}
	at := 1
	for at < len(os.Args) && os.Args[at] != "--" {
		at++
	}
	if at == len(os.Args) {
		t.Fatal("missing worker arguments")
	}
	probe := myce.MachineProbe{OS: runtime.GOOS, Arch: runtime.GOARCH}
	err := cli.RunWithJoiningDiscovery(os.Args[at+1:], probe, unavailableJoiningDiscovery{})
	if err != nil {
		t.Fatal(err)
	}
}

type unavailableJoiningDiscovery struct{}

func (unavailableJoiningDiscovery) Browse(context.Context) ([]string, error) {
	return nil, errors.New("Bonjour blocked by fixture")
}

func proveDevJoiningWorkerReconnect(t *testing.T, ctx context.Context, root string, env []string, dev myce.Client) {
	t.Helper()
	identity, err := myce.LoadJoiningIdentity(filepath.Join(root, "joining-identity"))
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	origin, err := url.Parse(dev.URL)
	if err != nil {
		t.Fatal(err)
	}
	front, _, err := myce.ServeJoining(listener, httputil.NewSingleHostReverseProxy(origin), identity)
	if err != nil {
		t.Fatal(err)
	}
	defer front.Close()
	// Use a hostname to exercise the parallel saved-address and Bonjour paths.
	address := "https://localhost:" + fmt.Sprint(listener.Addr().(*net.TCPAddr).Port)
	path := filepath.Join(root, "worker-invitation.json")
	i := myce.Invitation{Version: 1, Fingerprint: identity.Fingerprint(), Token: dev.Token}
	if err := myce.WriteInvitation(path, i); err != nil {
		t.Fatal(err)
	}

	const name = "joined-dev-worker"
	var firstSession string
	for _, extra := range [][]string{{"--queue", address}, nil} {
		func() {
			args := []string{"-test.run=^TestDevJoiningWorkerFixture$", "--", "join", "--name", name, "--joining-file", path,
				"--state-dir", filepath.Join(root, "w"), "--gpu", "fake",
				"--fake-memory-gb", "8", "--heartbeat", "50ms",
				"--environment-cache-bytes", "1073741824"}
			cmd := exec.CommandContext(ctx, os.Args[0], append(args, extra...)...)
			cmd.Dir, cmd.Env = root, append(env, "MYCE_TEST_DEV_JOINING_WORKER=1", "MYCE_TEST_ROOT="+os.Getenv("MYCE_TEST_ROOT"))
			var output strings.Builder
			cmd.Stdout, cmd.Stderr = &output, &output
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			joined := false
			defer func() {
				if !joined {
					_ = cmd.Process.Signal(syscall.SIGTERM)
					if err := <-done; err != nil {
						t.Errorf("joining worker exit: %v\n%s", err, sanitizeSmokeEvidence(output.String(), root, dev.Token))
					}
				}
			}()
			var firstSeen time.Time
			for {
				select {
				case err := <-done:
					joined = true
					t.Fatalf("worker exited before checking in: %v\n%s", err, sanitizeSmokeEvidence(output.String(), root, dev.Token))
				default:
				}
				var snapshot myce.Snapshot
				err := dev.Call(ctx, "GET", "/api/status?view=snapshot", nil, &snapshot)
				if err != nil && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
				for _, m := range snapshot.Machines {
					if m.ID == name && !m.Gone && !m.Leaving && m.Session != "" && m.Session != firstSession {
						if firstSeen.IsZero() {
							firstSeen = m.LastSeen
						} else if m.LastSeen.After(firstSeen) {
							firstSession = m.Session
							return
						}
					}
				}
				if err := waitPause(ctx, 25*time.Millisecond); err != nil {
					t.Fatal("worker did not rejoin the dev queue", err)
				}
			}
		}()
	}
	t.Log("PASS: a joined worker restarted and checked in over pinned HTTPS with Bonjour unavailable")
}
