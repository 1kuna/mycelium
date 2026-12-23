package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// However setup of an XPU attempt ends, what ignores SIGTERM is killed at
// once, unless it holds a card. Then it is left running, and reported for a
// person. Setup is given no devices, so only the attempt says it is XPU work.
func TestXPUSetupIsNeverKilledWithACard(t *testing.T) {
	if testSlice() == "" {
		t.Skip("needs a delegated cgroup")
	}
	previous := xpuMajors
	xpuMajors = []uint32{5} // /dev/ptmx stands in for a card
	t.Cleanup(func() { xpuMajors = previous })
	const leavesChild = `(trap "" HUP TERM INT; exec /bin/sh -c 'echo $$ >> pids; sleep 300') & until [ -s pids ]; do sleep 0.01; done`
	r := New(Config{Slice: testSlice()})
	// Each returns the exit of the step, nil when its worker is gone.
	ends := map[string]func(*testing.T, contract.ProcessSpec) <-chan contract.Exit{
		"worker death": func(t *testing.T, s contract.ProcessSpec) <-chan contract.Exit {
			worker, _ := startInWorker(t, s)
			setupStarted(t, s, 2)
			if err := worker.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			_ = worker.Wait()
			return nil
		},
		"cancel": func(t *testing.T, s contract.ProcessSpec) <-chan contract.Exit {
			proc, err := r.Start(t.Context(), s)
			if err != nil {
				t.Fatal(err)
			}
			setupStarted(t, s, 2)
			go proc.Kill()
			return proc.Done()
		},
		"exit": func(t *testing.T, s contract.ProcessSpec) <-chan contract.Exit {
			s.Command[2] = strings.Replace(s.Command[2], stubbornTree, leavesChild, 1)
			proc, err := r.Start(t.Context(), s)
			if err != nil {
				t.Fatal(err)
			}
			setupStarted(t, s, 1)
			return proc.Done()
		},
		// Its plan says nothing of the attempt, and it has no container.
		"older release": func(t *testing.T, s contract.ProcessSpec) <-chan contract.Exit {
			s.WithWorker, s.Container = false, contract.Container{}
			worker, custody := startInWorker(t, s)
			_ = worker.Wait()
			setupStarted(t, s, 2)
			data, err := os.ReadFile(planPath(s.Dirs.Root))
			if err != nil {
				t.Fatal(err)
			}
			var old map[string]json.RawMessage
			if err := json.Unmarshal(data, &old); err != nil || old["xpu"] == nil {
				t.Fatalf("the plan does not name an XPU attempt: %v", err)
			}
			delete(old, "xpu")
			if data, err = json.Marshal(old); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(planPath(s.Dirs.Root), data, 0o600); err != nil {
				t.Fatal(err)
			}
			proc, err := r.Adopt(t.Context(), custody, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			go proc.Kill()
			return proc.Done()
		},
	}
	for how, end := range ends {
		for _, card := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/card=%v", how, card), func(t *testing.T) {
				script := stubbornTree
				if card {
					script = "exec 9<>/dev/ptmx; " + script
				}
				s := inContainer(t, spec(t, script))
				s.XPU, s.WithWorker = s.Container.Ref, true
				contained := how != "older release"
				group := filepath.Join(testSlice(), containerCgroup(s.Container))
				if !contained {
					s.Ref.Job += "-" + s.Container.Ref.Job[len(s.Container.Ref.Job)-4:]
					group = filepath.Join(testSlice(), attemptCgroup(s.Ref))
				}
				t.Cleanup(func() { _ = os.WriteFile(filepath.Join(group, "cgroup.kill"), []byte("1"), 0) })
				done := end(t, s)
				if !card {
					within := 5 * time.Second
					if contained {
						ctx, cancel := context.WithTimeout(t.Context(), within)
						defer cancel()
						if err := r.EmptyContainer(ctx, s.Container, false); err != nil {
							t.Fatalf("setup without a card kept its container: %v", err)
						}
					}
					if done != nil {
						select {
						case <-done:
						case <-time.After(within):
							t.Fatal("setup without a card did not end")
						}
					}
					if left := readPids(t, filepath.Join(s.Dirs.Work, "pids")); slices.ContainsFunc(left, alive) {
						t.Fatalf("setup without a card is still running: %v", left)
					}
					return
				}
				ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
				defer cancel()
				if contained {
					err := r.EmptyContainer(ctx, s.Container, false)
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("a held card read as empty: %v", err)
					}
				}
				<-ctx.Done()
				owner := s.XPU
				if !contained {
					owner = s.Ref // its plan doesn't name the attempt
				}
				if !slices.ContainsFunc(r.(*Runner).CardWaits(), func(w contract.CardWait) bool {
					return w.Ref == owner && w.Left && w.For > time.Second && strings.Contains(w.Process, "(pid ")
				}) {
					t.Fatalf("a held card was not reported: %+v", r.(*Runner).CardWaits())
				}
				for _, pid := range readPids(t, filepath.Join(s.Dirs.Work, "pids")) {
					if !alive(pid) {
						t.Fatal("killed setup that held a card")
					}
				}
				if done != nil {
					select {
					case <-done:
						t.Fatal("reported an exit while setup held a card")
					default:
					}
				}
				waitFor(t, "setup left running, not frozen", func() bool {
					state, err := os.ReadFile(filepath.Join(group, "cgroup.events"))
					return err == nil && strings.Contains(string(state), "frozen 0")
				})
				if err := os.WriteFile(filepath.Join(group, "cgroup.kill"), []byte("1"), 0); err != nil {
					t.Fatal(err)
				}
				if contained {
					if err := r.EmptyContainer(t.Context(), s.Container, false); err != nil {
						t.Fatal(err)
					}
				}
				if done != nil {
					<-done
				}
				if left := r.(*Runner).CardWaits(); len(left) != 0 {
					t.Fatalf("still waiting for %+v", left)
				}
			})
		}
	}
}

// A retried attempt's container never stands for its predecessor's.
func TestContainerIgnoresAnotherID(t *testing.T) {
	if testSlice() == "" {
		t.Skip("needs a delegated cgroup")
	}
	s := inContainer(t, spec(t, stubbornTree))
	r := New(Config{Slice: testSlice()})
	start(t, r, s)
	pids := treeStarted(t, s)
	other := s.Container
	other.ID, other.Root = "fedcba9876543210fedcba9876543210", t.TempDir()
	if err := r.EmptyContainer(t.Context(), other, true); err != nil {
		t.Fatal(err)
	}
	for _, pid := range pids {
		if !alive(pid) {
			t.Fatal("emptying another container killed this one")
		}
	}
}

// Work that wasn't given a card is ended with SIGKILL, so it must not be
// able to open one.
func TestOnlyXPUWorkOpensACard(t *testing.T) {
	sys := t.TempDir()
	for _, node := range []string{"card1", "renderD128", "card1-DP-1"} {
		if err := os.MkdirAll(filepath.Join(sys, "0000:03:00.0", "drm", node), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if got := driNodes(filepath.Join(sys, "*")); !slices.Contains(got, "/dev/dri/card1") || !slices.Contains(got, "/dev/dri/renderD128") {
		t.Fatalf("device files %v", got)
	}
	const card = "/dev/full" // stands in for one
	previous := xpuNodes
	xpuNodes = func() []string { return []string{card} }
	t.Cleanup(func() { xpuNodes = previous })
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	modes := map[string]linuxHost{}
	if m := sandboxMode(); m.enforcer == "bwrap" {
		modes["bwrap"] = linuxHost{enforcer: m.enforcer, tool: m.tool}
	}
	if landlockABI() >= 1 {
		modes["landlock"] = linuxHost{enforcer: "landlock"}
	}
	if len(modes) == 0 {
		t.Skip("needs bubblewrap or Landlock")
	}
	for name, h := range modes {
		for _, xpu := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/xpu=%v", name, xpu), func(t *testing.T) {
				r := &Runner{}
				r.once.Do(func() { r.exe, r.host = exe, h })
				var logs logBuf
				s := spec(t, "echo ran; exec 3<>"+card+" && echo opened")
				s.Isolation, s.Logs = "unsandboxed", &logs
				if xpu {
					s.XPU = s.Ref
				}
				waitExitOf(t, start(t, r, s), 20*time.Second)
				if got := strings.Contains(logs.String(), "opened"); got != xpu || !strings.Contains(logs.String(), "ran") {
					t.Fatalf("opened = %v: %s", got, logs.String())
				}
			})
		}
	}
}
