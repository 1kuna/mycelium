package worker

import (
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestExitCreditCarriesRawReading(t *testing.T) {
	at := time.Date(2026, 12, 28, 21, 0, 0, 0, time.UTC)
	w := &worker{
		inventory: contract.Inventory{LogicalCPUs: 4},
		sample:    contract.Sample{CPU: &contract.CPUReading{At: at, Demand: 8}, CPUFrom: at.Add(-time.Second), CPUTo: at},
	}
	before := w.sample
	w.gone = []coreSpan{{start: at.Add(-time.Second), end: at, cores: 2}}
	creditExit(&w.sample, 2)
	if w.sample.FreeCPUs != 2 || w.sample.CPU.UnverifiedExit(4) != 2 || before.CPU.ExitCredit != 0 ||
		w.sample.CPU.Demand != before.CPU.Demand || !w.sample.CPU.At.Equal(at) {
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
