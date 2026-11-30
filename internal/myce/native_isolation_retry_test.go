package myce

import (
	"testing"
	"time"
)

func TestFreshNativeIsolationCheckReopensHost(t *testing.T) {
	q, clock, m, probeSpec := observationFixture(t)
	s := spec("experiment")
	s.Resumable = false
	s.Needs.Platform = Platform{Required: []string{"cpu"}}
	s.Needs.MemoryGB = 1
	s.Isolation = "sandboxed"
	submitted := submit(t, q, s)
	a := check(t, q, m, nil).Job
	if a == nil || a.ID != submitted.ID {
		t.Fatalf("no first attempt: %+v", a)
	}
	r := result(a, false)
	r.Interrupted = true
	r.ExecutionEvidence = unstartedExecution(a.Attempt)
	r.ExecutionCause = &RuntimeCause{Operation: "launch", Class: launchRefused, Predicate: nativeIsolationSetup,
		PrelaunchRefused: true, LaunchRefusal: "native_isolation_namespace_tools_missing"}
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	held := job(t, q, submitted.ID)
	refusal := held.NativeIsolationRefusals[hostID(&m)]
	if held.State != "paused" || refusal.Attempt != a.Attempt {
		t.Fatalf("missing isolation pause: state=%s refusal=%+v", held.State, refusal)
	}
	probe := Job{Machine: m.ID, StartedAt: &refusal.At, Spec: Spec{Isolation: "sandboxed"}}
	if refusal.verifiedBy(&probe) {
		t.Fatal("accepted a check started before the refusal was recorded")
	}
	if next := check(t, q, m, nil).Job; next != nil {
		t.Fatal("ordinary heartbeat cleared a refusal")
	}
	clock.Advance(time.Second)
	probeSpec.Workload = nil
	probeSpec.AllowedMachines = []string{m.ID}
	probeSpec.ExtensionDigest = registeredExtension(t, q, probeSpec.Extension).Digest
	probeSpec.SizeHint = SizeHint{MemoryGB: 1, HostMemoryGB: 1}
	probeSpec.ExtensionCheck = &ExtensionCheckRequest{Work: "extension:sample", Directory: t.TempDir()}
	startedProbe := startObservation(t, q, m, probeSpec)
	if err := q.Complete(result(&startedProbe, true)); err != nil {
		t.Fatal(err)
	}
	if got := job(t, q, submitted.ID); got.State != "queued" || len(got.NativeIsolationRefusals) != 0 {
		t.Fatalf("fresh accepted check did not clear the host refusal: state=%s refusals=%+v", got.State, got.NativeIsolationRefusals)
	}
	if next := check(t, q, m, nil).Job; next == nil || next.ID != submitted.ID || next.Attempt != a.Attempt+1 {
		t.Fatalf("fresh check did not restore placement for the same job: %+v", next)
	}
}
