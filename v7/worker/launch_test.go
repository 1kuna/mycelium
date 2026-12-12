package worker

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestRuntimeLaunchFindings(t *testing.T) {
	for _, code := range []string{contract.CauseDiskHeadroom, contract.CauseMemoryHeadroom, "launch_busy", "launch_unavailable"} {
		cause := contract.Cause{Operation: "launch", Class: "host", Code: code, Reason: "public launch finding"}
		t.Run(code+"/refused", func(t *testing.T) {
			h := newHarness(t)
			failure := &contract.CauseError{Cause: cause, Err: errors.New("private runtime error")}
			h.w.cfg.Runner = failedInstaller{err: fmt.Errorf("private runtime context: %w", failure)}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRefused), false)
			h.cycle()
			if r, ok := h.report(ref1); !ok || r.Started || r.Cause == nil || *r.Cause != cause {
				t.Fatalf("refused launch lost the runtime finding: %+v", r)
			}
			h.api.mu.Lock()
			logs := strings.Join(h.api.logs, "")
			h.api.mu.Unlock()
			if !strings.Contains(logs, cause.Reason) || strings.Contains(logs, "private runtime") {
				t.Fatalf("refusal log: %q", logs)
			}
			select {
			case <-h.w.sampleWake:
			default:
				t.Fatal("launch refusal did not request a fresh sample")
			}
		})
		t.Run(code+"/supervised", func(t *testing.T) {
			h := newHarness(t)
			h.runner.waiting = true
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			<-h.w.sampleWake // the ordinary sample requested at start
			h.runner.proc(0).exit(contract.Exit{Cause: &cause})
			h.until(func() bool { _, ok := h.api.result(); return ok }, false)
			if r, _ := h.api.result(); r.Outcome != contract.OutcomeHostFault || r.StartedAt != nil || r.Cause == nil || *r.Cause != cause {
				t.Fatalf("supervised launch lost the runtime finding: %+v", r)
			}
			select {
			case <-h.w.sampleWake:
			default:
				t.Fatal("supervisor failure did not request a fresh sample")
			}
			if h.w.readInv != (code == "launch_unavailable") {
				t.Fatalf("inventory refresh for %s: %t", code, h.w.readInv)
			}
		})
	}
}
