package worker

import (
	"context"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestExitCreditCarriesRawReading(t *testing.T) {
	at := time.Date(2026, 12, 28, 21, 0, 0, 0, time.UTC)
	w := &worker{
		inventory: contract.Inventory{LogicalCPUs: 4},
		sample:    contract.Sample{CPU: &contract.CPUReading{At: at}, CPUFrom: at.Add(-time.Second), CPUTo: at},
	}
	before := w.sample
	w.gone = []coreSpan{{start: at.Add(-time.Second), end: at, cores: 2}}
	creditExit(&w.sample, 2)
	if w.sample.FreeCPUs != 2 || w.sample.MeasuredCPUs(4) != 0 || before.CPU.ExitCredit != 0 ||
		!w.sample.CPU.At.Equal(at) {
		t.Fatalf("exit credit changed the raw CPU observation: before=%+v after=%+v", before.CPU, w.sample.CPU)
	}
	s := contract.Sample{
		CPU: &contract.CPUReading{At: at.Add(time.Second), Idle: 2}, CPUFrom: at, CPUTo: at.Add(time.Second), FreeCPUs: 2,
	}
	w.freeGoneLocked(&s)
	if s.CPU.ExitCredit != 0 || s.FreeCPUs != 2 || len(w.gone) != 0 {
		t.Fatalf("fresh CPU reading retained exit credit: %+v, gone=%+v", s.CPU, w.gone)
	}
}

func TestExitCreditIgnoresRepeatedCPUInterval(t *testing.T) {
	at := time.Unix(100, 0)
	a := &attempt{}
	a.rec.StartedAt = at
	s := contract.Sample{At: at, CPUTo: at}
	a.beside.observe(s, contract.AttemptReading{}, 8)
	s.At = at.Add(time.Second)
	s.CPUFrom, s.CPUTo = s.CPUTo, s.At
	a.beside.observe(s, contract.AttemptReading{CPUSeconds: 1}, 8)

	s.At = s.At.Add(100 * time.Millisecond)
	a.beside.observe(s, contract.AttemptReading{CPUSeconds: 1.001}, 8)
	w := &worker{sample: s, inventory: contract.Inventory{LogicalCPUs: 8}}
	w.freeCoresLocked(a, s.At)
	if got := w.sample.FreeCPUs; got != 1 {
		t.Fatalf("credited %.3f cores after an old interval repeated, want 1", got)
	}
}

type exitCPUProbe struct {
	contract.Prober
	called chan struct{}
	result chan contract.CPUInterval
}

func (p *exitCPUProbe) CPUAfterExit(ctx context.Context) (contract.CPUInterval, error) {
	p.called <- struct{}{}
	select {
	case result := <-p.result:
		return result, nil
	case <-ctx.Done():
		return contract.CPUInterval{}, ctx.Err()
	}
}

func exitCPUHarness(t *testing.T) (*worker, *exitCPUProbe, time.Time) {
	t.Helper()
	h := newHarness(t)
	w := h.w
	p := &exitCPUProbe{called: make(chan struct{}, 3), result: make(chan contract.CPUInterval, 1)}
	w.cfg.Prober, w.ctx = p, h.ctx
	at := w.clock.Now()
	w.inventory.LogicalCPUs = 8
	w.sample = contract.Sample{FreeCPUs: 2, CPU: &contract.CPUReading{At: at, ExitCredit: 2}}
	return w, p, at
}

func awaitExitCPU(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatalf("missing %s", what)
	}
}

func TestExitCPUReadingWakesCheckinWithConfirmedRoom(t *testing.T) {
	w, p, at := exitCPUHarness(t)
	w.mu.Lock()
	w.checkExitCPULocked()
	w.mu.Unlock()

	awaitExitCPU(t, p.called, "CPU reading")
	p.result <- contract.CPUInterval{At: at.Add(200 * time.Millisecond), IdleFraction: .5}
	awaitExitCPU(t, w.wake, "check-in wake")
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sample.CPU.AfterExit == nil || w.sample.MeasuredCPUs(8) != 2 || w.sample.FreeCPUs != 2 || w.sample.CPU.ExitCredit != 2 {
		t.Fatalf("post-exit reading must confirm room without increasing the protected placement fields: %+v", w.sample)
	}
}

func TestExitCPUReadingCoalescesExitsIntoOneFollowup(t *testing.T) {
	w, p, at := exitCPUHarness(t)
	w.mu.Lock()
	w.checkExitCPULocked()
	w.mu.Unlock()

	awaitExitCPU(t, p.called, "first CPU reading")
	w.mu.Lock()
	w.checkExitCPULocked()
	w.checkExitCPULocked()
	w.mu.Unlock()

	p.result <- contract.CPUInterval{At: at.Add(200 * time.Millisecond), IdleFraction: .125}
	awaitExitCPU(t, w.wake, "first check-in wake")
	awaitExitCPU(t, p.called, "follow-up CPU reading")
	finished := at.Add(400 * time.Millisecond)
	p.result <- contract.CPUInterval{At: finished, IdleFraction: .25}
	awaitExitCPU(t, w.wake, "follow-up check-in wake")
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.exitCPUChecks != 0 || !w.sample.CPU.AfterExit.At.Equal(finished) {
		t.Fatalf("overlapping exits did not complete in one follow-up: %+v", w.sample.CPU)
	}
	select {
	case <-p.called:
		t.Fatal("overlapping exits started an extra reading")
	default:
	}
}

func TestExitCPUReadingSurvivesLaunch(t *testing.T) {
	w, p, at := exitCPUHarness(t)
	w.mu.Lock()
	w.checkExitCPULocked()
	w.mu.Unlock()
	awaitExitCPU(t, p.called, "CPU reading")

	w.mu.Lock()
	w.probeGeneration++
	w.unpaired++
	w.mu.Unlock()

	p.result <- contract.CPUInterval{At: at.Add(200 * time.Millisecond), IdleFraction: .125}
	awaitExitCPU(t, w.wake, "check-in wake during launch")
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sample.MeasuredCPUs(8) != 1 {
		t.Fatal("launch discarded the measured idle core")
	}
}
