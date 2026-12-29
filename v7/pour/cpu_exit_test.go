package pour

import (
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestExitCreditNeedsMeasuredRoom(t *testing.T) {
	for _, os := range []string{"linux", "darwin"} {
		t.Run(os, func(t *testing.T) {
			w := newWorld(box("a", 8, 24, os))
			j := work("next", time.Minute, 2, 1, os)
			j.v.Variants[0].FirstRunHost = gb
			w.submit(j)
			s := w.snapshot()
			m := &s.Machines[0]
			m.Sample.FreeCPUs = 2
			m.Sample.CPU = &contract.CPUReading{At: t0, Demand: 20, ExitCredit: 2}
			p := New().Plan(s)
			if len(p.Starts) != 0 || !strings.Contains(p.Reasons[j.v.ID].Detail, "0.0 are idle") {
				t.Fatalf("an exit on a busy host must wait for a reading: starts=%+v waits=%+v", p.Starts, p.Reasons)
			}

			// Production and interactive work keep their existing admission.
			for _, class := range []string{"production", "interactive"} {
				s.Jobs[0].Class = class
				if p := New().Plan(s); len(p.Starts) != 1 || len(p.Stops) != 0 {
					t.Fatalf("%s start changed: starts=%+v stops=%+v", class, p.Starts, p.Stops)
				}
			}
			s.Jobs[0].Class = "experiment"

			for _, reading := range []contract.CPUReading{
				{At: t0, Idle: 1, Demand: 20, ExitCredit: 1}, // explicitly idle, despite prior load
				{At: t0, Demand: 8, ExitCredit: 2},           // full, no backlog
				{At: t0, Demand: 9, ExitCredit: 2},           // full, plus the sampler
				{At: t0, ExitCredit: 2},                      // unavailable demand reading
			} {
				m.Sample.CPU = &reading
				if p := New().Plan(s); len(p.Starts) != 1 {
					t.Fatalf("refill without observed backlog waited: reading=%+v waits=%+v", reading, p.Reasons)
				}
			}
			m.Sample.CPU = &contract.CPUReading{At: t0.Add(time.Second), Idle: 2}
			if p := New().Plan(s); len(p.Starts) != 1 {
				t.Fatalf("new reading did not open the host: %+v", p.Reasons)
			}
		})
	}
}
