package worker

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func order(act contract.DirectiveAction, cause contract.StopCause) contract.CheckinReply {
	return contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: act, Save: act == contract.ActStop, Grace: 30 * time.Second, Cause: cause}}}
}

func TestPauseAndResumeInPlace(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.cycle()
	if r, _ := h.report(ref1); !r.CanPause || r.CanMove != contract.MoveSaves || r.StaysWhy != "" {
		t.Fatalf("offers %+v", r)
	}
	p := h.runner.proc(0)
	h.api.push(order(contract.ActPause, ""))
	h.until(h.phase(ref1, contract.PhaseFrozen), true)
	if _, _, frozen, _ := p.state(); !frozen {
		t.Fatal("not paused")
	}
	h.api.push(order(contract.ActResume, ""))
	h.until(h.phase(ref1, contract.PhaseRunning), true)
	h.api.push(order(contract.ActPause, ""))
	h.until(h.phase(ref1, contract.PhaseFrozen), true)
	h.api.push(order(contract.ActStop, contract.StopMove)) // it has to run to save
	h.until(h.phase(ref1, contract.PhaseSaving), true)
	if terminated, _, frozen, _ := p.state(); frozen || terminated != 1 {
		t.Fatalf("frozen %v, told to stop %d times", frozen, terminated)
	}
	p.exit(contract.Exit{})
}

// Work that says it can't be saved stays, long past the stop's grace. Only a stop that has
// to end it does.
func TestARefusedSave(t *testing.T) {
	for cause, ends := range map[contract.StopCause]bool{contract.StopMove: false, contract.StopOff: false, contract.StopMemory: true, contract.StopCancel: true} {
		t.Run(string(cause), func(t *testing.T) {
			h := newHarness(t)
					h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable)}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			p := h.runner.proc(0)
			h.api.push(order(contract.ActStop, cause))
			h.until(h.phase(ref1, contract.PhaseSaving), true)
			if err := os.WriteFile(filepath.Join(h.runner.spec(0).Dirs.Checkpoint, contract.CheckpointRefused), []byte("it uses io_uring"), 0o600); err != nil {
				t.Fatal(err)
			}
			if ends {
				h.until(func() bool { _, killed, _, _ := p.state(); return killed == 1 }, true)
				return
			}
			h.until(h.phase(ref1, contract.PhaseRunning), true)
			h.clock.Advance(5 * time.Minute)
			h.cycle()
			if r, _ := h.report(ref1); r.StaysWhy != "it uses io_uring" || r.CanMove != "" || r.Stopping {
				t.Fatalf("report %+v", r)
			}
			if _, killed, _, _ := p.state(); killed != 0 {
				t.Fatal("the stop's timer ended it anyway")
			}
			p.exit(contract.Exit{})
		})
	}
}
