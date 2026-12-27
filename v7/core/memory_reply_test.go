package core

import (
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestJobReplyRetainsEveryMemoryAttempt(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("run"))
	ref := e.start("m", "s")
	const gib = 1 << 30
	_, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m", Session: "s",
		Attempts: []contract.AttemptReport{running(ref)},
		Sample: contract.Sample{At: e.clock.Now(), Attempts: []contract.AttemptReading{
			{Ref: ref, HighWater: map[string]uint64{"ram": 2 * gib}, Clean: true},
		}}})
	if err != nil {
		t.Fatal(err)
	}
	e.checkin("m", "s") // the retained report confirms the first attempt is gone
	ref = e.start("m", "s")
	if live := e.job(j.ID).MemoryAttempts; len(live) != 2 || live[1].MemoryEnvelope == nil ||
		live[1].MemoryEnvelope.Pools["ram"] != (contract.MemoryPoolCharge{GiB: 1, Source: contract.MemoryDeclared}) {
		t.Fatalf("live memory history = %+v, want the second attempt's declared charge", live)
	}
	fp := uint64(2 * gib)
	stopReading := &contract.MemoryStopReading{At: e.clock.Now(), Pools: map[string]contract.StopPool{
		"ram": {FootprintBytes: &fp, FreeBytes: gib, ReserveBytes: gib, Pressure: true},
	}}
	report := running(ref)
	report.Stopping, report.StopKind, report.MemoryAtStop = true, contract.StopMemory, stopReading
	e.checkin("m", "s", report)
	cause := &contract.Cause{Operation: "stop", Class: "planned", Code: "memory"}
	if err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: ref, Machine: "m", Session: "s", Released: true,
		Outcome: contract.OutcomePlanned, Cause: cause, PeakSamples: map[string]uint64{"ram": 2 * gib}}); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(time.Second) // the next start needs a reading from after the stop
	ref = e.start("m", "s")
	if err := e.complete("m", "s", ref, true, contract.OutcomeAccepted, nil); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	got := e.job(j.ID).MemoryAttempts
	if len(got) != 3 || got[0].Attempt != 1 || got[0].MemoryPeak == nil || got[0].MemoryPeak.HostGB != 2 || got[2].Attempt != 3 {
		t.Fatalf("memory history after reopen = %+v, want all three attempts and the peak from before machine loss", got)
	}
	if stop := got[0].Stop; stop == nil || stop.Outcome != contract.OutcomeHostFault ||
		stop.Cause == nil || stop.Cause.Class != "dropped" || stop.Readings != nil {
		t.Fatalf("worker loss = %+v, want dropped with no triggering sample", stop)
	}
	stop := got[1].Stop
	if stop == nil || stop.Kind != contract.StopMemory || stop.Outcome != contract.OutcomePlanned ||
		stop.Cause == nil || stop.Cause.Class != "planned" || stop.Readings == nil || !stop.Readings.At.Equal(stopReading.At) {
		t.Fatalf("second attempt = %+v, want a planned memory stop with its reading", got[1])
	}
	if p := stop.Readings.Pools["ram"]; p.FootprintBytes == nil || *p.FootprintBytes != fp ||
		p.FreeBytes != gib || p.ReserveBytes != gib || !p.Pressure || got[1].MemoryPeak.PoolsGB["ram"] != 2 {
		t.Fatalf("second attempt reading = %+v, peak = %+v", p, got[1].MemoryPeak)
	}
}
