package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/xefault"
)

const firstPCI, secondPCI = "0000:10:00.0", "0000:20:00.0"

type fakeXe struct {
	boot   string
	checks chan string
	result chan error
}

func (f *fakeXe) BootID() (string, error) { return f.boot, nil }
func (f *fakeXe) Follow(ctx context.Context, _ time.Time, _ string, ready func(), _ func(xefault.Event)) error {
	ready()
	<-ctx.Done()
	return ctx.Err()
}
func (f *fakeXe) Check(ctx context.Context, pci string) error {
	f.checks <- pci
	select {
	case err := <-f.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func xeHarness(t *testing.T) (*harness, *fakeXe) {
	h := newHarness(t)
	f := &fakeXe{boot: "boot-a", checks: make(chan string, 1), result: make(chan error, 1)}
	h.w.cfg.Xe = f
	h.w.inventory.Devices = []contract.Device{
		{ID: "xpu:0", Platform: "xpu", Identity: firstPCI},
		{ID: "xpu:1", Platform: "xpu", Identity: secondPCI},
	}
	h.w.loadXE()
	return h, f
}

func xeEvent(h *harness, pci, message string) {
	h.t.Helper()
	at := h.clock.Now()
	line, _ := json.Marshal(map[string]string{
		"MESSAGE":              "xe " + pci + ": [drm] " + message,
		"__CURSOR":             fmt.Sprintf("%d/%s", at.UnixMicro(), message),
		"__REALTIME_TIMESTAMP": fmt.Sprint(at.UnixMicro()),
	})
	e, ok := xefault.ParseJournal(line)
	if !ok {
		h.t.Fatalf("event %q did not parse", line)
	}
	h.w.observeXE(e)
}

func xeStart(ref contract.AttemptRef, card string) contract.Directive {
	return start(ref, func(l *contract.Launch) {
		l.Devices = []string{card}
		l.Variant.Target.Platform, l.Variant.Cards = "xpu", 1
	})
}

func requireSignals(t *testing.T, p *fakeProc, want int) {
	t.Helper()
	if term, kill, _, _ := p.state(); term != want || kill != 0 {
		t.Fatalf("got %d SIGTERM and %d SIGKILL, want %d SIGTERM", term, kill, want)
	}
}

func TestXeRecordedQueueFaultsDoNotStopSharedCardOrSibling(t *testing.T) {
	h, _ := xeHarness(t)
	shared := contract.AttemptRef{Job: "shared", Attempt: 1}
	sibling := contract.AttemptRef{Job: "sibling", Attempt: 1}
	for _, d := range []contract.Directive{xeStart(ref1, "xpu:0"), xeStart(sibling, "xpu:1"), xeStart(shared, "xpu:0")} {
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{d}})
		h.cycle()
		h.until(h.phase(d.Ref, contract.PhaseRunning), false)
		if d.Ref == sibling {
			xeEvent(h, firstPCI, "*ERROR* TLB invalidation fence timeout, seqno=35639 recv=35638")
			requireSignals(t, h.runner.proc(0), 0)
			xeEvent(h, firstPCI, "Tile0: GT0: Engine reset: engine_class=bcs, logical_mask: 0x1, guc_id=6, state=0x289")
			requireSignals(t, h.runner.proc(0), 1)
			requireSignals(t, h.runner.proc(1), 0)
		}
	}
	xeEvent(h, firstPCI, "Tile0: GT0: Fault response: Unsuccessful -ENOENT")
	requireSignals(t, h.runner.proc(0), 1)
	requireSignals(t, h.runner.proc(1), 0)
	requireSignals(t, h.runner.proc(2), 0)
	h.runner.proc(0).exit(contract.Exit{Signaled: true})
	h.until(func() bool { r, ok := h.api.result(); return ok && r.Ref == ref1 }, false)
	r, _ := h.api.result()
	if r.Outcome != contract.OutcomeJobFault || r.Cause.Code != contract.XPUEngineReset {
		t.Fatalf("engine reset result: %+v", r)
	}
	card := h.w.checkin().Sample.XPU[0]
	if card.State != contract.XPUReady || len(card.Events) != 3 ||
		card.Events[0].Scope != "diagnostic" || card.Events[1].Scope != "attempt" ||
		card.Events[2].Scope != "unattributed" || len(card.Events[2].Attempts) != 2 {
		t.Fatalf("event classification: %+v", card)
	}
}

func TestXeGTResetHoldsGrantsUntilCooperativeExitAndCompute(t *testing.T) {
	h, f := xeHarness(t)
	second := contract.AttemptRef{Job: "shared", Attempt: 1}
	sibling := contract.AttemptRef{Job: "sibling", Attempt: 1}
	for _, d := range []contract.Directive{xeStart(ref1, "xpu:0"), xeStart(second, "xpu:0"), xeStart(sibling, "xpu:1")} {
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{d}})
		h.cycle()
		h.until(h.phase(d.Ref, contract.PhaseRunning), false)
	}
	xeEvent(h, firstPCI, "Tile0: GT0: reset started")
	requireSignals(t, h.runner.proc(0), 1)
	requireSignals(t, h.runner.proc(1), 1)
	requireSignals(t, h.runner.proc(2), 0)
	xeEvent(h, firstPCI, "Tile0: GT0: reset done")
	h.cycle()
	select {
	case <-f.checks:
		t.Fatal("qualified before the card released its attempts")
	default:
	}
	waiting := contract.AttemptRef{Job: "waiting", Attempt: 1}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{xeStart(waiting, "xpu:0")}})
	h.cycle()
	h.until(h.phase(waiting, contract.PhaseRefused), false)

	for i := range 2 {
		h.runner.proc(i).exit(contract.Exit{Signaled: true})
	}
	h.until(func() bool { return len(f.checks) != 0 }, false)
	if pci := <-f.checks; pci != firstPCI {
		t.Fatalf("checked %s", pci)
	}
	if !h.w.checkin().Sample.XPUBlocked("xpu:0") {
		t.Fatal("a running compute check opened the card")
	}
	f.result <- errors.New("driver unavailable")
	h.until(func() bool { return h.w.checkin().Sample.XPU[0].State == contract.XPUCheckFailed }, false)
	h.clock.Advance(xeCheckRetry)
	h.until(func() bool { return len(f.checks) != 0 }, false)
	<-f.checks
	f.result <- nil
	h.until(func() bool { return !h.w.checkin().Sample.XPUBlocked("xpu:0") }, false)
	if r, ok := h.api.result(); !ok || r.Outcome != contract.OutcomeHostFault || !contract.XPUResetFault(r.Cause) {
		t.Fatalf("reset result: %+v", r)
	}
}

func TestXeWedgeFencesCardAcrossWorkerRestartAndQualifiesAfterBoot(t *testing.T) {
	h, f := xeHarness(t)
	xeEvent(h, firstPCI, "*ERROR* CRITICAL: Xe has declared device "+firstPCI+" as wedged.")
	h.cycle()
	if row := h.w.checkin().Sample.XPU[0]; row.State != contract.XPUWedged || len(row.Events) != 1 {
		t.Fatalf("wedge state: %+v", row)
	}
	h.w.xe = xeState{}
	h.w.loadXE()
	if row := h.w.checkin().Sample.XPU[0]; row.State != contract.XPUWedged || len(row.Events) != 1 {
		t.Fatalf("wedge state across restart: %+v", row)
	}
	select {
	case <-f.checks:
		t.Fatal("attempted compute against a declared wedge")
	default:
	}
	f.boot = "boot-b"
	h.w.loadXE()
	if row := h.w.checkin().Sample.XPU[0]; row.State != contract.XPUQualifying || len(row.Events) != 1 {
		t.Fatalf("wedge state after host boot: %+v", row)
	}
	h.cycle()
	h.until(func() bool { return len(f.checks) != 0 }, false)
	<-f.checks
	f.result <- nil
	h.until(func() bool { return !h.w.checkin().Sample.XPUBlocked("xpu:0") }, false)
}
