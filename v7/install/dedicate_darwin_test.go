package install

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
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
	for _, tc := range []struct {
		name                                      string
		loaded, noSession, detached, newJob       bool
		beforeUndoFails, restoreFails, startFails bool
		interruptDuringStop                       bool
		wantError                                 string
		wantEvents                                []string
	}{
		{name: "unloaded", wantEvents: []string{"undo"}},
		{name: "no GUI session", noSession: true, wantEvents: []string{"undo"}},
		{name: "loaded and idle", loaded: true, wantEvents: []string{"bootout", "undo", "bootstrap"}},
		{name: "job already running", loaded: true, detached: true, wantError: "jobs finish"},
		{name: "job starts during stop", loaded: true, newJob: true, wantError: "jobs finish", wantEvents: []string{"bootout", "bootstrap"}},
		{name: "undo refuses before changing settings", loaded: true, beforeUndoFails: true, wantError: "could not begin undo", wantEvents: []string{"bootout", "undo", "bootstrap"}},
		{name: "cancelled during stop", loaded: true, interruptDuringStop: true, wantError: "context canceled", wantEvents: []string{"bootout", "bootstrap"}},
		{name: "undo fails", loaded: true, restoreFails: true, wantError: "left stopped", wantEvents: []string{"bootout", "undo"}},
		{name: "restart fails", loaded: true, startFails: true, wantError: "launchctl bootstrap gui/501", wantEvents: []string{"bootout", "undo", "bootstrap"}},
		{name: "detached supervisor without GUI", detached: true, noSession: true, wantError: "jobs finish"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := Layout{Home: t.TempDir(), OS: "darwin", Role: "worker"}
			if err := writeJSON(l.Config(), contract.NodeConfig{
				Host: "test-worker", Queue: "http://127.0.0.1:1", StateRoot: l.State(),
			}); err != nil {
				t.Fatal(err)
			}
			if tc.loaded && tc.detached {
				root := filepath.Join(l.State(), "attempts", "job-1")
				ref := contract.AttemptRef{Job: "job", Attempt: 1}
				dirs := contract.AttemptDirs{
					Root: root, Work: filepath.Join(root, "work"), Tmp: filepath.Join(root, "tmp"),
					Checkpoint: filepath.Join(root, "checkpoint"), Scratch: filepath.Join(root, "scratch"),
				}
				// Without exit proof the real custody check refuses to stop.
				if err := writeJSON(filepath.Join(l.State(), "custody", "job-1.json"), map[string]any{
					"ref": ref, "dirs": dirs, "custody": contract.Custody{Ref: ref, Dirs: dirs},
				}); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var events []string
			loaded, detached := tc.loaded, tc.detached
			service := Service
			t.Cleanup(func() { Service = service })
			Service = func(ctx context.Context, name string, args ...string) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if name != "launchctl" {
					t.Fatalf("unexpected service command: %s %v", name, args)
				}
				switch strings.Join(args, " ") {
				case "bootout gui/501/local.mycelium.worker":
					events = append(events, "bootout")
					loaded, detached = false, tc.newJob
					if tc.interruptDuringStop {
						cancel()
					}
				case "bootstrap gui/501 " + l.Unit():
					events = append(events, "bootstrap")
					if tc.startFails {
						return errors.New("could not load test agent")
					}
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
					case "print gui/501/local.mycelium.worker":
						if loaded {
							return nil, nil
						}
						return nil, launchctlServiceNotFound{}
					case "print gui/501":
						if tc.noSession {
							return nil, launchctlStatus(112)
						}
						return nil, nil
					case "asuser 501 /bin/launchctl list":
						if loaded {
							return []byte("103 0 local.mycelium.worker\n"), nil
						}
						return nil, nil
					}
				case "/bin/ps":
					if args[0] == "-xww" {
						if args[2] != "501" {
							t.Fatalf("checked ps for UID %s, want the worker UID", args[2])
						}
					}
					return sharedBinaryPS(l, detached, args), nil
				}
				t.Fatalf("unexpected probe %s %v", name, args)
				return nil, nil
			}}
			var out bytes.Buffer
			err := p.undoDedicatedWorker(ctx, l, "501", &out, func() (bool, error) {
				events = append(events, "undo")
				if tc.beforeUndoFails {
					return false, errors.New("could not begin undo")
				}
				if tc.restoreFails {
					return true, errors.New("could not restore test setting")
				}
				return true, nil
			})
			if tc.wantError == "" && err != nil || tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
				t.Fatalf("undo returned %v, want %q", err, tc.wantError)
			}
			if !slices.Equal(events, tc.wantEvents) {
				t.Fatalf("undo ran %v, want %v", events, tc.wantEvents)
			}
			if want := slices.Contains(tc.wantEvents, "bootstrap") && !tc.startFails; strings.Contains(out.String(), "Restarted the Mac worker.") != want {
				t.Fatalf("restart report %q, want success message %t", out.String(), want)
			}
		})
	}
}
