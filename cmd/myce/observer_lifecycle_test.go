package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

type observerFixtureProcess struct {
	PID                           int
	Birth, State, PPID, PGID, SID string
	ExitStatus, Probe             string
	Absent                        bool
}

// Linux starttime is measured in ticks since boot and survives exec. Parse past
// comm's closing parenthesis because comm can contain spaces and parentheses.
func sampleObserverFixtureProcess(pid int) observerFixtureProcess {
	p := observerFixtureProcess{PID: pid}
	if err := syscall.Kill(pid, 0); err != nil {
		p.Probe = err.Error()
		p.Absent = errors.Is(err, syscall.ESRCH)
	} else {
		p.Probe = "ok"
	}
	if runtime.GOOS != "linux" {
		return p
	}
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return p
	}
	end := strings.LastIndexByte(string(data), ')')
	if end < 0 {
		return p
	}
	fields := strings.Fields(string(data[end+1:]))
	if len(fields) >= 20 {
		p.State, p.PPID, p.PGID, p.SID, p.Birth = fields[0], fields[1], fields[2], fields[3], fields[19]
	}
	if len(fields) >= 50 && p.State == "Z" {
		p.ExitStatus = fields[49] // Linux wait status, including signal bits.
	}
	return p
}

type observerFixtureReport struct {
	Observer, Supervisor observerFixtureProcess
}

func observerFixtureExitEvidence(before, after observerFixtureProcess) string {
	switch {
	case after.Absent:
		return "PID absent"
	case before.Birth == "" || after.Birth == "":
		return "process identity unavailable"
	case before.Birth != after.Birth:
		return "PID reused"
	case after.State == "Z":
		return "original observer is a zombie"
	default:
		return "original process still present"
	}
}

func TestObserverFixtureLifecycle(t *testing.T) {
	if mode := os.Getenv("MYCE_OBSERVER_LIFECYCLE_HELPER"); mode != "" {
		binary := devTestBinary(t)
		registry, err := sharedProfileRoot()
		if err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(registry, "retained-receipt")
		if err = os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err = saveProfileJSON(filepath.Join(dir, "receipt.json"), profileReceipt{JobID: "fixture-job", Status: "queued", Observation: "armed", ArmNonce: "arm"}); err != nil {
			t.Fatal(err)
		}
		cfg := profileObserver{Queue: os.Getenv("MYCE_OBSERVER_TEST_QUEUE")}
		if err = saveProfileJSON(filepath.Join(registry, "fixture.json"), sharedProfileRegistration{Directory: dir, Observer: cfg, Token: "fixture", Expires: time.Now().Add(time.Hour)}); err != nil {
			t.Fatal(err)
		}
		lock, err := profileLock(filepath.Join(registry, "observer.lock"))
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()
		if err = startSharedObserver(context.Background(), binary, registry, lock); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var status observerDiagnostic
		wait(t, ctx, func() bool {
			return readProfileJSON(filepath.Join(registry, "observer.status"), &status) == nil && status.PID > 0
		})
		var supervision observerSupervision
		_ = readProfileJSON(filepath.Join(registry, "observer.supervision"), &supervision)
		report := observerFixtureReport{Observer: sampleObserverFixtureProcess(status.PID)}
		if supervision.PID > 0 {
			report.Supervisor = sampleObserverFixtureProcess(supervision.PID)
		}
		if err = saveProfileJSON(os.Getenv("MYCE_OBSERVER_TEST_REPORT"), report); err != nil {
			t.Fatal(err)
		}
		if mode == "managed" {
			var b [1]byte
			_, _ = os.Stdin.Read(b[:])
		}
		return // Suite teardown, rather than this test, owns the detached observer.
	}
	binary := devTestBinary(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	defer server.Close()
	for _, mode := range []string{"fixture", "managed"} {
		t.Run(mode, func(t *testing.T) {
			tmp := t.TempDir()
			report := filepath.Join(tmp, "observer-pid.json")
			cmd := exec.Command(os.Args[0], "-test.run=^TestObserverFixtureLifecycle$", "-test.count=1")
			for _, e := range os.Environ() {
				if !strings.HasPrefix(e, "MYCE_TEST_ROOT=") {
					cmd.Env = append(cmd.Env, e)
				}
			}
			fixtureTmp := tmp
			if mode == "fixture" && runtime.GOOS == "linux" {
				// Fleet jobs use a symlink for TMPDIR to keep socket paths short.
				fixtureTmp = filepath.Join(tmp, "tmp")
				if err := os.Symlink(t.TempDir(), fixtureTmp); err != nil {
					t.Fatal(err)
				}
			}
			// Reuse the compiled image while giving the child suite its own copy
			// and ownership of its detached observer teardown.
			cmd.Env = append(cmd.Env, "TMPDIR="+fixtureTmp, "MYCE_OBSERVER_LIFECYCLE_HELPER="+mode, "GATE_TEST_CLI_BINARY="+binary, "MYCE_OBSERVER_TEST_QUEUE="+server.URL, "MYCE_OBSERVER_TEST_REPORT="+report)
			// Receipts can outlive the executable fixture (ordinary consumers keep
			// them in a checkout). Deleting the fixture is not observer teardown.
			if mode == "fixture" {
				cmd.Env = append(cmd.Env, "MYCE_DEV_SESSION_ROOT="+filepath.Join(tmp, "registrations"))
			}
			var input io.WriteCloser
			if mode == "managed" {
				cmd.Env = append(cmd.Env, "MYCE_PROCESS_SESSION=1")
				cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
				var err error
				input, err = cmd.StdinPipe()
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cmd.Process.Kill() })
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			var initial observerFixtureReport
			var lastProbe observerFixtureProcess
			defer func() {
				if !t.Failed() {
					return
				}
				t.Logf("fixture-owner pid=%d exit=%v; observer at publication: %+v; supervisor: %+v", cmd.Process.Pid, cmd.ProcessState, initial.Observer, initial.Supervisor)
				if lastProbe.PID > 0 {
					t.Logf("last exit probe: %s: %+v", observerFixtureExitEvidence(initial.Observer, lastProbe), lastProbe)
				}
				for _, before := range []observerFixtureProcess{initial.Observer, initial.Supervisor} {
					if before.PID > 0 {
						after := sampleObserverFixtureProcess(before.PID)
						t.Logf("at failure: %s: %+v", observerFixtureExitEvidence(before, after), after)
					}
				}
				var cleanup map[int][]string
				if err := readProfileJSON(report+".cleanup", &cleanup); err == nil {
					t.Logf("fixture cleanup matches: %v", cleanup)
				} else if mode == "fixture" {
					t.Log("fixture cleanup matches unavailable")
				}
			}()
			wait(t, ctx, func() bool { return readProfileJSON(report, &initial) == nil && initial.Observer.PID > 0 })
			pid := initial.Observer.PID
			t.Cleanup(func() {
				// Never signal a reused PID during failure cleanup.
				if runtime.GOOS == "linux" {
					current := sampleObserverFixtureProcess(pid)
					if current.Birth == "" || current.Birth != initial.Observer.Birth {
						return
					}
				}
				_ = syscall.Kill(pid, syscall.SIGKILL)
			})
			if mode == "managed" {
				sid, err := unix.Getsid(pid)
				if err != nil {
					t.Fatal(err)
				}
				if sid != cmd.Process.Pid {
					input.Close()
					_ = cmd.Wait()
					t.Fatalf("observer escaped worker session: sid=%d worker=%d", sid, cmd.Process.Pid)
				}
				// The worker's session/group signal must reach an observer even after its
				// submitting command has returned, on normal or cancelled attempt cleanup.
				if err = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil {
					t.Fatal(err)
				}
				_ = input.Close()
				_ = cmd.Wait()
			} else if err := cmd.Wait(); err != nil {
				t.Fatal("fixture owner failed teardown", err)
			}
			for {
				lastProbe = sampleObserverFixtureProcess(pid)
				if lastProbe.Absent {
					break
				}
				if err := waitPause(ctx, 30*time.Millisecond); err != nil {
					t.Fatalf("observer exit not confirmed within the 30s fixture deadline: %v", err)
				}
			}
			if mode == "fixture" {
				dirs, _ := filepath.Glob(filepath.Join(fixtureTmp, "myce-cli-tests-*"))
				if len(dirs) != 0 {
					t.Fatal("fixture retained after observer stopped", pid)
				}
			}
		})
	}
}

func TestSharedObserverCancellationPreservesArms(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { cancel(); w.WriteHeader(http.StatusUnauthorized) }))
	defer server.Close()
	root := t.TempDir()
	clock := &waitClock{now: time.Now()}
	dir, entry, lock := sharedWatchFixture(t, root, server.URL, clock)
	if err := runSharedProfileLoop(ctx, root, lock, clock, waitPause); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var r profileReceipt
	if err := readProfileJSON(filepath.Join(dir, "receipt.json"), &r); err != nil || r.Observation != "armed" || r.ObservationError != "" {
		t.Fatalf("shutdown disarmed durable receipt: %+v %v", r, err)
	}
	if _, err := os.Stat(entry); err != nil {
		t.Fatal("shutdown retired registration", err)
	}
}
