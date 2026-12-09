package wsl

import (
	"context"
	"testing"

	"mycelium/v7/contract"
)

type testRunner struct {
	contract.Runner
	starts int
}

type testProcess struct{ contract.Process }

func (r *testRunner) Start(_ context.Context, s contract.ProcessSpec) (contract.Process, error) {
	if err := s.Record(contract.Custody{Ref: s.Ref, Dirs: s.Dirs}); err != nil {
		return nil, err
	}
	r.starts++
	return &testProcess{}, nil
}

func TestConfirmReplayRetainsExactProcess(t *testing.T) {
	r := &testRunner{}
	b := &Server{runner: r, decisions: map[string]*decision{}, processes: map[string]contract.Process{}}
	s := contract.ProcessSpec{Ref: contract.AttemptRef{Job: "job", Attempt: 1}, Dirs: contract.AttemptDirs{Root: Mount + "/attempts/job-1"}}
	var custody contract.Custody
	if err := b.Begin(Begin{ID: "start", Spec: s}, &custody); err != nil || custody.Ref != s.Ref {
		t.Fatalf("begin returned custody %+v and error %v", custody, err)
	}
	if r.starts != 0 {
		t.Fatal("process started before confirmation")
	}
	for range 2 {
		var committed bool
		if err := b.Confirm(Confirm{ID: "start", Commit: true}, &committed); err != nil || !committed {
			t.Fatalf("confirmation returned %v and error %v", committed, err)
		}
	}
	if r.starts != 1 {
		t.Fatalf("replayed confirmation launched %d processes", r.starts)
	}
	if err := b.Begin(Begin{ID: "aborted", Spec: s}, &custody); err != nil {
		t.Fatal(err)
	}
	if err := b.Confirm(Confirm{ID: "aborted"}, new(bool)); err == nil {
		t.Fatal("aborted start succeeded")
	}
	if _, err := b.process("aborted"); err == nil || r.starts != 1 {
		t.Fatalf("aborted start changed custody: starts=%d, err=%v", r.starts, err)
	}
}
