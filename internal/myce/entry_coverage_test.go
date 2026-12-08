package myce

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

var coverageSource FileRef

// Profile-shaped submissions carry a frozen source archive in the file store.
func coverageStore(t *testing.T, q *Queue, dir string) {
	t.Helper()
	if err := q.ConfigureFileStore(dir, 1<<20, true); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(path, []byte("source"), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := IdentifyFile(path)
	if err != nil {
		t.Fatal(err)
	}
	coverageSource = ref
	if err := os.WriteFile(q.files.BlobPath(ref.SHA256), []byte("source"), 0600); err != nil {
		t.Fatal(err)
	}
}

func coverageEntrySpec(name, recipe, key string) Spec {
	s := cpuSpec(1, 1)
	s.Name, s.ProfileMemory, s.SubmissionKey = name, identityHash(recipe), key
	s.RequireTarget, s.AuthoringOrigin = true, OriginAdapter
	s.Files = FileManifest{".myce-source.tar": coverageSource}
	return s
}

// The first machine is the one placement prefers (the less scarce host).
func coverageMachines() (Machine, Machine) {
	linux, darwin := cpuMachine("linux", "linux", "cpu", 8, 32), cpuMachine("darwin", "darwin", "cpu", 8, 32)
	darwin.CapabilityProfile.OS, darwin.CapabilityProfile.Arch = "darwin", "arm64"
	return darwin, linux
}

// A ceiling is attempt-owned, including older workers that report exit 1 plus
// kernel events without setting OutOfMemory. It must never poison coverage.
func TestEntryCoverageResourceFailuresKeepTypeEligible(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		auto, production, oom bool
		cause                 *RuntimeCause
		events                *MemoryEventCounts
	}{
		{name: "resource limit", cause: &RuntimeCause{Operation: "command", Class: "resource_limit"}},
		{name: "reported resource OOM", oom: true, cause: &RuntimeCause{Operation: "command", Class: "resource_limit"}, events: &MemoryEventCounts{OOM: 1, OOMKill: 3, OOMGroupKill: 1}},
		{name: "RSS guard", oom: true, cause: &RuntimeCause{Operation: "command", Class: rssLimitExceeded, RSSLimit: &RSSLimitEvidence{ObservedBytes: 3 << 30, LimitBytes: 2 << 30, Quality: "owned_session_rss"}}},
		{name: "kernel OOM", oom: true, events: &MemoryEventCounts{Max: 43719, OOM: 1, OOMKill: 3, OOMGroupKill: 1}},
		{name: "kernel kill at ceiling", oom: true, events: &MemoryEventCounts{Max: 1, OOMKill: 1}},
		{name: "uncapped pool pressure", auto: true, events: &MemoryEventCounts{OOMKill: 1}},
		{name: "production explicit limit", production: true, oom: true, events: &MemoryEventCounts{OOM: 1, OOMGroupKill: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			coverageStore(t, q, t.TempDir())
			preferred, other := coverageMachines()
			preferred.MemoryEnforcement = cgroupMemoryEnforcement
			check(t, q, preferred, nil)
			check(t, q, other, nil)
			s := coverageEntrySpec("limited", "recipe", "first")
			s.Needs.MemoryGB, s.Needs.HostMemoryGB = 0, 2
			limit := 2.125
			if tc.oom {
				s.MemoryLimitGB = &limit
			}
			if tc.auto {
				s.Needs.Memory, s.Needs.HostMemoryGB = "auto", 0
			}
			if tc.production {
				s.Priority, s.Class = "production", "production"
				s.Targets = []ExecutionTarget{{"darwin", "arm64", "cpu"}}
			}
			queued := submit(t, q, s)
			run := check(t, q, preferred, nil).Job
			if run == nil || run.ID != queued.ID {
				t.Fatal("not assigned", run)
			}
			if err := q.Started(result(run, false)); err != nil {
				t.Fatal(err)
			}
			clock.Advance(time.Second)
			r := result(run, false)
			code := 1
			r.ExecutionCause = &RuntimeCause{Operation: "command", Class: "command_exit", ExitCode: &code}
			if tc.cause != nil {
				r.ExecutionCause = tc.cause
			}
			peak, resident := 2.13, 2.08
			r.MemoryPeak = &AttemptMemoryPeak{HostGB: &resident, NonreclaimableGB: &resident, CgroupGB: &peak, Events: tc.events,
				Learned: &memoryRunPeaks{RAM: memoryRunPool{PeakGB: resident}}}
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			got := job(t, q, queued.ID)
			if got.EntryCoverage != nil && len(got.EntryCoverage.Findings) != 0 {
				t.Fatal("resource failure learned coverage", got.EntryCoverage)
			}
			for _, rec := range q.s.EntryCoverage {
				if len(rec.Skipped) != 0 {
					t.Fatal("resource failure persisted skip", rec)
				}
			}
			want, wantCause := "failed", "resource_limit"
			if tc.auto {
				want, wantCause = "queued", memoryPressureCause
			} else if tc.cause != nil {
				wantCause = tc.cause.Class
			}
			if got.State != want || got.Losses != 0 || got.InfrastructureRetries != 0 {
				t.Fatalf("state=%s reason=%s losses=%d infra=%d", got.State, got.Reason, got.Losses, got.InfrastructureRetries)
			}
			if len(got.AttemptHistory) != 1 {
				t.Fatal(got.AttemptHistory)
			}
			h := got.AttemptHistory[0]
			if h.OutOfMemory != tc.oom || h.Interrupted != tc.auto || h.ExecutionCause == nil || h.ExecutionCause.Class != wantCause || strings.Contains(h.Reason, "coverage") {
				t.Fatalf("lost cause: %+v", h)
			}
			if len(got.MemoryAttempts) != 1 || got.MemoryAttempts[0].MemoryEnvelope == nil || got.MemoryAttempts[0].MemoryPeak == nil {
				t.Fatal("lost memory evidence", got.MemoryAttempts)
			}
			facts := got.MemoryAttempts[0]
			if facts.MemoryEnvelope.HostGB != run.MemoryEnvelope.HostGB || facts.MemoryEnvelope.LimitHostGB != run.MemoryEnvelope.LimitHostGB {
				t.Fatal("lost bound", facts.MemoryEnvelope)
			}
			events := facts.MemoryPeak.Events
			if (events == nil) != (tc.events == nil) || events != nil && *events != *tc.events {
				t.Fatal("lost bound/events", got.MemoryAttempts)
			}
			if tc.oom && (run.Memory == nil || run.Memory.LimitGB != limit || h.Reason != "command exceeded explicit memory limit") {
				t.Fatalf("lost explicit limit: %+v, %s", run.Memory, h.Reason)
			}
			nextSpec := s
			nextSpec.SubmissionKey = "next"
			next := submit(t, q, nextSpec)
			if tc.auto {
				var retry *Job
				for _, offer := range check(t, q, preferred, nil).Attempts {
					if offer.ID == queued.ID {
						retry = offer.Job
						break
					}
				}
				if retry == nil || retry.Attempt <= run.Attempt || retry.Memory == nil || retry.Memory.RAM.ChargeGB != 2*resident {
					t.Fatal("memory recovery did not retain type/grow bound", retry)
				}
			} else if retry := check(t, q, preferred, nil).Job; retry == nil || retry.ID != next.ID {
				t.Fatal("type was skipped", retry)
			}
		})
	}
}
