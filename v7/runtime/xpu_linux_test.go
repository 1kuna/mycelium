package runtime

import (
	"context"
	"errors"
	"slices"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// Setup left by an XPU attempt is killed unless it holds a card. One that
// does and ignores SIGTERM is left running, and reported for a person.
func TestXPUSetupIsKilledOnlyWithoutACard(t *testing.T) {
	if testSlice() == "" {
		t.Skip("needs a delegated cgroup")
	}
	previous := xpuMajors
	xpuMajors = []uint32{5} // /dev/ptmx stands in for a card
	t.Cleanup(func() { xpuMajors = previous })
	for name, holds := range map[string]bool{"without": false, "with": true} {
		t.Run(name, func(t *testing.T) {
			script := stubbornTree
			if holds {
				script = "exec 9<>/dev/ptmx; " + script
			}
			s := inContainer(t, spec(t, script))
			r := New(Config{Slice: testSlice()})
			start(t, r, s)
			pids := treeStarted(t, s)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			err := r.EmptyContainer(ctx, s.Container, false)
			if !holds {
				if err != nil || slices.ContainsFunc(pids, alive) {
					t.Fatalf("setup without a card kept its container: %v", err)
				}
				return
			}
			var stuck *contract.CauseError
			if !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &stuck) || stuck.Cause.Reason == "" {
				t.Fatalf("a held card was not reported: %v", err)
			}
			for _, pid := range pids {
				if !alive(pid) {
					t.Fatal("killed setup that held a card")
				}
				if f, err := statFields(pid); err != nil || f[0] == "T" {
					t.Fatalf("left setup stopped: %v %v", f, err)
				}
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
			if err := r.EmptyContainer(t.Context(), s.Container, false); err != nil {
				t.Fatal(err)
			}
		})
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
