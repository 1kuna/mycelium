package worker

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestLegacyEvictionRequiresPrivateCurrentBinding(t *testing.T) {
	h, _ := replicatedWorker(t)
	reply := contract.CheckinReply{Binding: &contract.CheckinBinding{Round: 1, Term: 1}, Period: time.Second}
	pairs := []contract.DemandPair{{Key: "file/a"}}
	h.w.noteEvictionBinding(reply, false)
	if permit := h.w.guardEviction(h.ctx, pairs); permit != nil {
		t.Fatal("retired cluster authorized shared cache eviction")
	}

	h.w.noteEvictionBinding(reply, true)
	permit := h.w.guardEviction(h.ctx, pairs)
	if permit == nil {
		t.Fatal("private cache eviction lacks a permit")
	}
	calls := 0
	remove := func() error {
		calls++
		return nil
	}
	if err := permit(0, remove); err != nil || calls != 1 {
		t.Fatalf("private eviction called %d times: %v", calls, err)
	}
	if err := permit(0, remove); err != nil || calls != 1 {
		t.Fatalf("replayed eviction called %d times: %v", calls, err)
	}

	permit = h.w.guardEviction(h.ctx, pairs)
	reply.Binding.Term++
	reply.Binding.Round++
	h.w.noteEvictionBinding(reply, true)
	if err := permit(0, remove); err != nil || calls != 1 {
		t.Fatalf("old term allowed eviction: %d calls, %v", calls, err)
	}

	permit = h.w.guardEviction(h.ctx, pairs)
	h.w.invalidateDemand()
	if err := permit(0, remove); err != nil || calls != 1 {
		t.Fatalf("invalidated eviction called %d times: %v", calls, err)
	}
}

func TestMovedWorkerKeepsOldDemandIndex(t *testing.T) {
	h := newHarness(t)
	path := filepath.Join(h.root, "demand.index")
	if err := os.WriteFile(path, []byte("unused index"), 0600); err != nil {
		t.Fatal(err)
	}
	h.crash()
	h.boot()
	if got, err := os.ReadFile(path); err != nil || string(got) != "unused index" {
		t.Fatalf("plain worker changed the legacy demand index: %q, %v", got, err)
	}
}
