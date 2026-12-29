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
	s := contract.Sample{At: at, CPUTo: at.Add(time.Millisecond)}
	a.beside.observe(s, contract.AttemptReading{}, 8)
	s.At = at.Add(time.Second)
	s.CPUFrom, s.CPUTo = s.CPUTo, s.CPUTo.Add(time.Second)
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

func TestExitCPUReadingCoalescesAndWakesCheckin(t *testing.T) {
	h := newHarness(t)
	w := h.w
	p := &exitCPUProbe{called: make(chan struct{}, 3), result: make(chan contract.CPUInterval, 1)}
	w.cfg.Prober, w.ctx = p, h.ctx
	at := w.clock.Now()
	w.mu.Lock()
	w.inventory.LogicalCPUs = 8
	w.sample = contract.Sample{FreeCPUs: 1, CPU: &contract.CPUReading{At: at, ExitCredit: 1}}
	w.checkExitCPULocked()
	w.checkExitCPULocked()
	w.checkExitCPULocked()
	w.mu.Unlock()

	select {
	case <-p.called:
	case <-time.After(time.Second):
		t.Fatal("exit did not request a CPU reading")
	}
	p.result <- contract.CPUInterval{At: at.Add(200 * time.Millisecond), IdleFraction: .5}
	select {
	case <-w.wake:
	case <-time.After(time.Second):
		t.Fatal("CPU reading did not wake the check-in")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sample.CPU.AfterExit == nil || w.sample.MeasuredCPUs(8) != 4 || w.sample.FreeCPUs != 1 || w.sample.CPU.ExitCredit != 1 {
		t.Fatalf("post-exit reading replaced the protected placement fields: %+v", w.sample)
	}
	select {
	case <-p.called:
		t.Fatal("overlapping exits started a second CPU reading")
	default:
	}
}
