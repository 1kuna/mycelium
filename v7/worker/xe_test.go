package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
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
	follow func(context.Context, string, func(), func(xefault.Event)) error
}

func (f *fakeXe) BootID() (string, error) { return f.boot, nil }
func (f *fakeXe) Follow(ctx context.Context, boot string, ready func(), event func(xefault.Event)) error {
	if f.follow != nil {
		return f.follow(ctx, boot, ready, event)
	}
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
	f := &fakeXe{boot: "boot-a", checks: make(chan string, 2), result: make(chan error, 2)}
	h.w.cfg.Xe = f
	w, stop := h.w, h.stop
	t.Cleanup(func() {
		stop()
		w.xeChecks.Wait()
	})
	h.w.inventory.Devices = []contract.Device{
		{ID: "xpu:0", Platform: "xpu", Identity: firstPCI},
		{ID: "xpu:1", Platform: "xpu", Identity: secondPCI},
	}
	h.w.loadXE()
	h.w.xeMonitor(true)
	h.until(func() bool { return len(f.checks) == 2 }, false)
	for range 2 {
		<-f.checks
		f.result <- nil
	}
	h.until(func() bool {
		sample := h.w.checkin().Sample
		return !sample.XPUBlocked("xpu:0") && !sample.XPUBlocked("xpu:1")
	}, false)
	return h, f
}

func xeEvent(h *harness, pci, message string) {
	h.t.Helper()
	at := h.clock.Now()
	line, _ := json.Marshal(map[string]string{
		"MESSAGE":               "xe " + pci + ": [drm] " + message,
		"__REALTIME_TIMESTAMP":  fmt.Sprint(at.UnixMicro()),
		"__MONOTONIC_TIMESTAMP": fmt.Sprint(at.UnixMicro()),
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
			requireSignals(t, h.runner.proc(0), 0)
			requireSignals(t, h.runner.proc(1), 0)
		}
	}
	xeEvent(h, firstPCI, "Tile0: GT0: Fault response: Unsuccessful -ENOENT")
	requireSignals(t, h.runner.proc(0), 0)
	requireSignals(t, h.runner.proc(1), 0)
	requireSignals(t, h.runner.proc(2), 0)
	h.runner.proc(0).exit(contract.Exit{})
	h.until(func() bool { r, ok := h.api.result(); return ok && r.Ref == ref1 }, false)
	r, _ := h.api.result()
	if r.Outcome != contract.OutcomeAccepted {
		t.Fatalf("engine reset blamed the sole candidate: %+v", r)
	}
	card := h.w.checkin().Sample.XPU[0]
	if card.State != contract.XPUReady || len(card.Events) != 3 ||
		card.Events[0].Scope != "diagnostic" || card.Events[1].Scope != "unattributed" ||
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
	h.w.xeMonitor(true)
	if row := h.w.checkin().Sample.XPU[0]; row.State != contract.XPUQualifying || len(row.Events) != 1 {
		t.Fatalf("wedge state after host boot: %+v", row)
	}
	h.cycle()
	h.until(func() bool { return len(f.checks) == 2 }, false)
	for range 2 {
		<-f.checks
		f.result <- nil
	}
	h.until(func() bool { return !h.w.checkin().Sample.XPUBlocked("xpu:0") }, false)
}

func TestXeLateQueueFaultLeavesRemainingAttemptRunning(t *testing.T) {
	h, _ := xeHarness(t)
	second := contract.AttemptRef{Job: "remaining", Attempt: 1}
	for _, d := range []contract.Directive{xeStart(ref1, "xpu:0"), xeStart(second, "xpu:0")} {
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{d}})
		h.cycle()
		h.until(h.phase(d.Ref, contract.PhaseRunning), false)
	}
	h.runner.proc(0).exit(contract.Exit{})
	h.until(h.phase(ref1, contract.PhaseExited), false)
	h.clock.Advance(time.Second)
	xeEvent(h, firstPCI, "Tile0: GT0: Fault response: Unsuccessful -ENOENT")
	requireSignals(t, h.runner.proc(1), 0)
	card := h.w.checkin().Sample.XPU[0]
	if len(card.Events) != 1 || card.Events[0].Scope != "unattributed" {
		t.Fatalf("late fault was attributed: %+v", card.Events)
	}
}

func TestXeJournalGapClearsIncompleteResetOnlyAfterCompute(t *testing.T) {
	for _, gap := range []string{"outage", "loss notice"} {
		t.Run(gap, func(t *testing.T) {
			h, f := xeHarness(t)
			xeEvent(h, firstPCI, "Tile0: GT0: reset started")
			switch gap {
			case "outage":
				h.w.xeMonitor(false)
			case "loss notice":
				const row = `{"_TRANSPORT":"driver","MESSAGE_ID":"e9bf28e6e834481bb6f48f548ad13606","MESSAGE":"Missed 40 kernel messages","__REALTIME_TIMESTAMP":"100000001"}`
				e, ok := xefault.ParseJournal([]byte(row))
				if !ok {
					t.Fatal("loss notice did not reach the worker")
				}
				h.w.observeXE(e)
			}
			if s := h.w.checkin().Sample; !s.XPUMonitorUnavailable || !s.XPUBlocked("xpu:0") || !s.XPUBlocked("xpu:1") {
				t.Fatalf("journal gap left a card eligible: %+v", s.XPU)
			}
			h.cycle()
			if len(f.checks) != 0 {
				t.Fatal("compute started without a journal")
			}
			// A restarted follower sees the retained start again. The gap
			// could have swallowed its terminal record.
			xeEvent(h, firstPCI, "Tile0: GT0: reset started")
			h.w.xeMonitor(true)
			h.until(func() bool { return len(f.checks) == 2 }, false)
			for range 2 {
				<-f.checks
				f.result <- nil
			}
			h.until(func() bool {
				s := h.w.checkin().Sample
				return !s.XPUBlocked("xpu:0") && !s.XPUBlocked("xpu:1")
			}, false)
		})
	}
}

func TestXeNewBootReplaysWedgeBeforePlacement(t *testing.T) {
	h, f := xeHarness(t)
	f.boot = "boot-b"
	h.w.loadXE()
	replayed := make(chan string, 1)
	caughtUp := make(chan struct{})
	f.follow = func(ctx context.Context, boot string, ready func(), event func(xefault.Event)) error {
		event(xefault.Event{At: h.clock.Now().Add(-time.Minute), PCI: firstPCI, Kind: contract.XPUWedge})
		replayed <- boot
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-caughtUp:
			ready()
		}
		<-ctx.Done()
		return ctx.Err()
	}
	ctx, cancel := context.WithCancel(h.ctx)
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		h.w.watchXE(ctx)
	}()
	t.Cleanup(func() { cancel(); <-watched })
	select {
	case boot := <-replayed:
		if boot != f.boot {
			t.Fatalf("followed boot %q, want %q", boot, f.boot)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not replay the journal")
	}
	h.cycle()
	if s := h.w.checkin().Sample; !s.XPUMonitorUnavailable || s.XPU[0].State != contract.XPUWedged || len(f.checks) != 0 {
		t.Fatalf("opened the card during boot replay: %+v", s.XPU)
	}
	close(caughtUp)
	h.until(func() bool { return len(f.checks) != 0 }, false)
	if pci := <-f.checks; pci != secondPCI {
		t.Fatalf("attempted to qualify pre-start wedge on %s", pci)
	}
	f.result <- nil
	h.until(func() bool { return !h.w.checkin().Sample.XPUBlocked("xpu:1") }, false)
	if !h.w.checkin().Sample.XPUBlocked("xpu:0") {
		t.Fatal("startup replay failed to keep the wedged card held")
	}
}

func TestXeStateWriteFailureHoldsCardAcrossRestart(t *testing.T) {
	h, _ := xeHarness(t)
	if err := os.Mkdir(h.w.xePath()+".tmp", 0700); err != nil {
		t.Fatal(err)
	}
	xeEvent(h, firstPCI, "*ERROR* CRITICAL: Xe has declared device "+firstPCI+" as wedged.")
	h.w.xe = xeState{}
	h.w.loadXE()
	h.w.xeMonitor(true)
	if !h.w.checkin().Sample.XPUBlocked("xpu:0") {
		t.Fatal("the failed wedge write let the card back after restart")
	}
}

func TestXeUnreadableStateRequiresCompute(t *testing.T) {
	h, f := xeHarness(t)
	if err := os.WriteFile(h.w.xePath(), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	h.w.xe = xeState{}
	h.w.loadXE()
	h.w.xeMonitor(true)
	if !h.w.checkin().Sample.XPUBlocked("xpu:0") {
		t.Fatal("unreadable state let the card back")
	}
	h.until(func() bool { return len(f.checks) != 0 }, false)
	for range 2 {
		<-f.checks
		f.result <- nil
	}
	h.until(func() bool { return !h.w.checkin().Sample.XPUBlocked("xpu:0") }, false)
}

type exitedXeRunner struct{ *fakeRunner }

func (exitedXeRunner) Exited(contract.Custody) bool { return true }

func TestXeRestartAfterExitBeforeResultReportsSavedStop(t *testing.T) {
	h, _ := xeHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{xeStart(ref1, "xpu:0")}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	xeEvent(h, firstPCI, "Tile0: GT0: reset started")
	requireSignals(t, h.runner.proc(0), 1)
	h.stop()
	h.w.wg.Wait()
	h.runner.proc(0).exit(contract.Exit{Signaled: true})
	recs, err := readRecords(h.root)
	if err != nil || len(recs) != 1 || recs[0].Result != nil || recs[0].XeStop != contract.XPUGTStart {
		t.Fatalf("expected exited tree with only a saved stop, got %d records, err %v", len(recs), err)
	}

	cfg := h.config()
	cfg.Runner = exitedXeRunner{h.runner}
	w, err := newWorker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	h.ctx, h.stop = context.WithCancel(context.Background())
	t.Cleanup(func() { h.stop(); w.wg.Wait() })
	if err := w.start(h.ctx); err != nil {
		t.Fatal(err)
	}
	h.w = w
	h.cycle()
	if r, ok := h.report(ref1); !ok || r.Phase != contract.PhaseExited {
		t.Fatalf("queue did not receive exited custody: %+v", r)
	}
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	if r, _ := h.api.result(); r.Outcome != contract.OutcomeHostFault || !contract.XPUResetFault(r.Cause) || r.Ref != ref1 {
		t.Fatalf("recovered result: %+v", r)
	}
}

func TestXeComputePassCannotPublishWhileStateWriteFails(t *testing.T) {
	h, f := xeHarness(t)
	tmp := h.w.xePath() + ".tmp"
	if err := os.Mkdir(tmp, 0700); err != nil {
		t.Fatal(err)
	}
	xeEvent(h, firstPCI, "Tile0: GT0: reset done")
	h.until(func() bool { return len(f.checks) == 2 }, false)
	for range 2 {
		<-f.checks
		f.result <- nil
	}
	h.until(func() bool {
		h.w.mu.Lock()
		defer h.w.mu.Unlock()
		return !h.w.xe.Cards[firstPCI].checking && !h.w.xe.Cards[secondPCI].checking
	}, false)
	if s := h.w.checkin().Sample; !s.XPUBlocked("xpu:0") || !s.XPUBlocked("xpu:1") {
		t.Fatalf("failed write let a compute check publish: %+v", s.XPU)
	}
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(xeCheckRetry)
	h.until(func() bool { return len(f.checks) == 2 }, false)
	for range 2 {
		<-f.checks
		f.result <- nil
	}
	h.until(func() bool {
		s := h.w.checkin().Sample
		return !s.XPUBlocked("xpu:0") && !s.XPUBlocked("xpu:1")
	}, false)
}
