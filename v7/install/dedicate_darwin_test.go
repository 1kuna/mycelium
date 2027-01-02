package install

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
	"mycelium/v7/worker"
)

func TestLockedAccountCheckUsesPayloadUID(t *testing.T) {
	roster := filepath.Join(t.TempDir(), "job-pool")
	command := lockedAccountCheck(roster)
	for _, uid := range []uint32{uint32(os.Geteuid()), uint32(os.Geteuid() + 1)} {
		if err := os.WriteFile(roster, fmt.Appendf(nil, "%d\n", uid), 0o600); err != nil {
			t.Fatal(err)
		}
		out, err := exec.CommandContext(t.Context(), command[0], command[1:]...).CombinedOutput()
		if uid == uint32(os.Geteuid()) {
			if err != nil || strings.TrimSpace(string(out)) != "hello" {
				t.Fatalf("expected UID refused: %v, %q", err, out)
			}
		} else if e := (*exec.ExitError)(nil); !errors.As(err, &e) || e.ExitCode() != setupJobWrongAccount {
			t.Fatalf("unexpected UID did not fail setup: %v, %q", err, out)
		}
	}
}

func TestLocalSetupStopsBeforeNextStepAndCanRetry(t *testing.T) {
	steps := []string{"prepare", "check", "join"}
	for i := range len(steps) + 1 {
		t.Run(fmt.Sprintf("interrupt-after-%d", i), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var history []string
			step := func(name string) func(context.Context) error {
				return func(context.Context) error {
					history = append(history, name)
					if len(history) == i {
						cancel()
					}
					return nil
				}
			}
			if i == 0 {
				cancel()
			}
			run := func(ctx context.Context) error {
				return finishLocalSetup(ctx, step("prepare"), step("check"), step("join"))
			}
			if err := run(ctx); !errors.Is(err, context.Canceled) || !slices.Equal(history, steps[:i]) {
				t.Fatalf("interrupted setup ran %v: %v", history, err)
			}
			if err := run(t.Context()); err != nil || !slices.Equal(history[i:], steps) {
				t.Fatalf("retry ran %v: %v", history[i:], err)
			}
		})
	}
}

// This runs with the real launcher and root-owned pool on a disposable Mac.
func TestLocalSetupRunsWithLockedAccount(t *testing.T) {
	if os.Getenv("MYCE_DISPOSABLE_SETUP_POOL") != "1" {
		t.Skip("needs the disposable hosted runner's job pool")
	}
	l, err := localLayout("", "worker")
	if err != nil {
		t.Fatal(err)
	}
	n := contract.NodeConfig{StateRoot: l.State(), CacheRoot: filepath.Join(l.State(), "cache")}
	var report bytes.Buffer
	if err := checkLockedPayload(t.Context(), l, n, &report); err != nil {
		t.Fatal(err)
	}
	t.Log(strings.TrimSpace(report.String()))
	if _, err := os.Lstat(l.Config()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("local check wrote a fleet config: %v", err)
	}
	if entries, err := os.ReadDir(filepath.Join(n.StateRoot, "attempts")); err != nil || len(entries) != 0 {
		t.Fatalf("local check left attempt files: %v, %v", entries, err)
	}
}

func TestDedicateRefusesAMacSomebodyUses(t *testing.T) {
	for name, c := range map[string]struct {
		n      contract.NodeConfig
		laptop bool
		refuse bool
	}{
		"laptop":        {laptop: true, refuse: true},
		"shared host":   {n: contract.NodeConfig{Role: "interactive"}, refuse: true},
		"services host": {n: contract.NodeConfig{Role: "services"}, refuse: true},
		"personal":      {n: contract.NodeConfig{Role: "node", Personal: true}, refuse: true},
		"lending app":   {n: contract.NodeConfig{PersonalApp: true}, refuse: true},
		"plain worker":  {n: contract.NodeConfig{Role: "node"}},
		"new Mac":       {},
	} {
		if got := notDedicated(c.n, c.laptop); (got != "") != c.refuse {
			t.Errorf("%s: %q", name, got)
		}
	}
	// The agents' workstation: a plain worker by its own configuration,
	// marked shared only at the queue.
	for _, c := range []struct {
		st     contract.HostState
		refuse bool
	}{{contract.HostState{Role: "interactive"}, true}, {contract.HostState{Role: "node", InteractiveReserveGB: 8}, true},
		{contract.HostState{}, true}, {contract.HostState{Role: "node"}, false}} {
		if got := sharedHost(c.st); (got != "") != c.refuse {
			t.Errorf("queue state %+v: %q", c.st, got)
		}
	}
	if sameName("\n", "") || sameName("yes\n", "closet mini") || !sameName("node1's Mac mini\n", "node1’s Mac mini") {
		t.Error("confirmation must be the computer's name")
	}
}

func TestDedicateUndoSkipsQueuePreflight(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	l, err := localLayout("", "worker")
	if err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(l.Config(), contract.NodeConfig{Host: "test-worker", Queue: "http://127.0.0.1:1"}); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(self, l.Binary()); err != nil {
		t.Fatal(err)
	}
	probe := installProbe
	t.Cleanup(func() { installProbe = probe })
	installProbe.output = func(context.Context, string, ...string) ([]byte, error) {
		t.Fatal("undo entered the setup service and queue preflight")
		return nil, nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // Reach the sudo boundary without running any privileged command.
	if err := dedicateCmd(ctx, []string{"--undo"}, io.Discard, io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatalf("undo did not reach the sudo boundary: %v", err)
	}
}

func TestUndoChecksLocalWorkWithQueueUnreachable(t *testing.T) {
	u, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	domain := "gui/" + u.Uid
	for _, tc := range []struct {
		name                                                 string
		loaded, noSession, detached, newJob, loginDuringUndo bool
		restoreFails, startFails, interruptDuringStop        bool
		filesRemain                                          bool
		wantError                                            string
		wantEvents                                           []string
	}{
		{name: "unloaded", wantEvents: []string{"undo", "bootstrap"}},
		{name: "no GUI session", noSession: true, wantEvents: []string{"undo"}},
		{name: "loaded and idle", loaded: true, wantEvents: []string{"bootout", "undo", "bootstrap"}},
		{name: "job already running", loaded: true, detached: true, wantError: "jobs finish", wantEvents: []string{"bootout", "bootstrap"}},
		{name: "job starts during stop", loaded: true, newJob: true, wantError: "jobs finish", wantEvents: []string{"bootout", "bootstrap"}},
		{name: "login during undo waits for custody", noSession: true, loginDuringUndo: true, wantEvents: []string{"undo"}},
		{name: "cancelled during stop", loaded: true, interruptDuringStop: true, wantError: "context canceled", wantEvents: []string{"bootout", "bootstrap"}},
		{name: "worker starts after failed undo and again after retry", loaded: true, restoreFails: true, wantError: "could not restore test setting", wantEvents: []string{"bootout", "undo", "bootstrap"}},
		{name: "restart fails", loaded: true, startFails: true, wantError: "launchctl bootstrap " + domain, wantEvents: []string{"bootout", "undo", "bootstrap"}},
		{name: "finished job still has files", loaded: true, filesRemain: true, wantError: "files to clean up", wantEvents: []string{"bootout", "bootstrap"}},
		{name: "detached supervisor without GUI", detached: true, noSession: true, wantError: "jobs finish"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := Layout{Home: t.TempDir(), OS: "darwin", Role: "worker"}
			if err := os.MkdirAll(l.State(), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := writeJSON(l.Config(), contract.NodeConfig{
				Host: "test-worker", Queue: "http://127.0.0.1:1", StateRoot: l.State(),
			}); err != nil {
				t.Fatal(err)
			}
			if err := writeFile(l.Unit(), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			if tc.filesRemain {
				root := filepath.Join(l.State(), "attempts", "job-1")
				if err := writeJSON(filepath.Join(l.State(), "custody", "job-1.json"), map[string]any{
					"ref": contract.AttemptRef{Job: "job", Attempt: 1},
					"dirs": contract.AttemptDirs{Root: root, Work: filepath.Join(root, "work"), Tmp: filepath.Join(root, "tmp"),
						Checkpoint: filepath.Join(root, "checkpoint"), Scratch: filepath.Join(root, "scratch")},
				}); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var events []string
			loaded, detached, noSession := tc.loaded, tc.detached, tc.noSession
			service := Service
			t.Cleanup(func() { Service = service })
			canServe := func() {
				t.Helper()
				lock, err := worker.TakeCustody(l.State())
				if err != nil {
					t.Fatalf("worker could not take custody after undo: %v", err)
				}
				_ = lock.Close()
			}
			Service = func(ctx context.Context, name string, args ...string) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if name == "/usr/bin/sudo" {
					return testUndoAsWorker(t, ctx, u, name, args...)
				}
				if name != "launchctl" {
					t.Fatalf("unexpected service command: %s %v", name, args)
				}
				switch strings.Join(args, " ") {
				case "bootout " + domain + "/local.mycelium.worker":
					events = append(events, "bootout")
					loaded, detached = false, detached || tc.newJob
					if tc.interruptDuringStop {
						cancel()
					}
				case "bootstrap " + domain + " " + l.Unit():
					events = append(events, "bootstrap")
					if tc.startFails {
						return errors.New("could not load test agent")
					}
					canServe()
					loaded = true
				default:
					t.Fatalf("unexpected launchctl operation: %v", args)
				}
				return nil
			}
			p := workerProbe{output: func(ctx context.Context, name string, args ...string) ([]byte, error) {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				switch name {
				case "/bin/launchctl":
					switch strings.Join(args, " ") {
					case "print " + domain + "/local.mycelium.worker":
						if loaded {
							return nil, nil
						}
						return nil, launchctlServiceNotFound{}
					case "print " + domain:
						if noSession {
							return nil, launchctlStatus(112)
						}
						return nil, nil
					case "asuser " + u.Uid + " /bin/launchctl list":
						return nil, nil
					}
				case "/bin/ps":
					return sharedBinaryPS(l, detached, args), nil
				}
				t.Fatalf("unexpected probe %s %v", name, args)
				return nil, nil
			}}
			var out bytes.Buffer
			run := func(fail bool) error {
				return p.undoDedicatedWorker(ctx, l, u, &out, func() error {
					events = append(events, "undo")
					if tc.loginDuringUndo {
						noSession, loaded = false, true
					}
					if lock, err := worker.TakeCustody(l.State()); !localfs.LockBusy(err) {
						if lock != nil {
							_ = lock.Close()
						}
						t.Fatalf("worker entering during restoration got %v, want custody busy", err)
					}
					if fail {
						return errors.New("could not restore test setting")
					}
					return nil
				})
			}
			err := run(tc.restoreFails)
			if tc.wantError == "" && err != nil || tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
				t.Fatalf("undo returned %v, want %q", err, tc.wantError)
			}
			if !slices.Equal(events, tc.wantEvents) {
				t.Fatalf("undo ran %v, want %v", events, tc.wantEvents)
			}
			if tc.loginDuringUndo {
				canServe()
			}
			if tc.restoreFails {
				if err := run(false); err != nil || !loaded {
					t.Fatalf("retry returned %v, worker loaded %t", err, loaded)
				}
			}
		})
	}
}

func TestUndoCustodyPreservesWorkerFileAndRefusesSymlink(t *testing.T) {
	u, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(t.TempDir(), "not-yet-joined")
	path := filepath.Join(state, worker.CustodyLockName)
	service := Service
	t.Cleanup(func() { Service = service })
	var creates int
	Service = func(ctx context.Context, name string, args ...string) error {
		creates++
		return testUndoAsWorker(t, ctx, u, name, args...)
	}
	lock, err := lockUndoCustody(t.Context(), state, u)
	if err != nil {
		t.Fatal(err)
	}
	first, err := lock.Stat()
	if err != nil || first.Mode().Perm() != 0o600 {
		t.Fatalf("new custody lock: %v, %v", first, err)
	}
	_ = lock.Close()
	lock, err = lockUndoCustody(t.Context(), state, u)
	if err != nil {
		t.Fatal(err)
	}
	second, err := lock.Stat()
	_ = lock.Close()
	if err != nil || !os.SameFile(first, second) {
		t.Fatalf("undo replaced the custody inode: %v", err)
	}
	target := filepath.Join(state, "other")
	if err := os.Rename(path, target); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	if lock, err := lockUndoCustody(t.Context(), state, u); err == nil {
		_ = lock.Close()
		t.Fatal("undo followed a custody lock symlink")
	}
	if creates != 1 {
		t.Fatalf("undo ran the worker's create command %d times, want 1", creates)
	}
}

func testUndoAsWorker(t *testing.T, ctx context.Context, u *user.User, name string, args ...string) error {
	t.Helper()
	if name != "/usr/bin/sudo" || len(args) < 4 || !slices.Equal(args[:4], []string{"-n", "-u", "#" + u.Uid, "/bin/sh"}) {
		t.Fatalf("unexpected worker command: %s %v", name, args)
	}
	// The test already runs as the worker account. Run the actual command.
	return exec.CommandContext(ctx, args[3], args[4:]...).Run()
}
