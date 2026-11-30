package main

import (
	"context"
	"encoding/json"
	"io"
	"mycelium/internal/myce"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestStatusJSONPressureView(t *testing.T) {
	q, _, _, _ := waitQueue(t)
	release := myce.RunningRelease{Version: "v1.2.3", Commit: "0123456789abcdef"}
	m := myce.Machine{CapabilityProfile: &myce.CapabilityProfile{Version: 0, OS: "linux", Arch: "amd64", LogicalCPUs: 8, MemoryLayout: "separate", SystemMemoryBytes: 16 << 30}, ID: "worker", Session: "running-session", GPU: "fake", FreeMemoryGB: 8, Release: &release}
	if _, err := fixtureQueueCheckin(q, myce.Checkin{Machine: m}); err != nil {
		t.Fatal(err)
	}
	live := myce.API{Queue: q, Token: "test-only"}.Handler()
	snapshot := myce.Snapshot{Machines: []*myce.Machine{{ID: "host", HostAvailableMemoryGB: 3, HostMemoryInUseGB: 1, FreeHostMemoryGB: 2}}, Jobs: []*myce.Job{{ID: "1234567890abcdef", State: "queued", DiagnosticCode: "host_memory_headroom"}}}
	exit := 1
	history := myce.Snapshot{Now: time.Date(2026, 10, 25, 0, 0, 0, 0, time.UTC), Jobs: []*myce.Job{
		{ID: "1234567890abcdef", State: "failed", Attempt: 2, Starts: 2, AttemptHistory: []myce.AttemptOutcome{
			{Attempt: 1, ExecutionCause: &myce.RuntimeCause{Operation: "launch", Class: "launch_refused", Predicate: "native_workdir_containment"}, Machine: "one", Session: "worker-session", State: "queued", Interrupted: true, OperatorStop: true, Reason: "requeued: stopped by operator"},
			{Attempt: 2, Machine: "one", Session: "worker-session", State: "failed", ExecutionCause: &myce.RuntimeCause{Operation: "command", Class: "command_exit", ExitCode: &exit}},
		}},
		{ID: "unrelated-job", State: "queued", Spec: myce.Spec{Name: "unrelated"}},
	}}
	history.Jobs[0].AdmissionWait = &myce.AdmissionWaitEvidence{
		First:        &myce.AdmissionWaitSnapshot{Predicate: "first"},
		Latest:       &myce.AdmissionWaitSnapshot{Predicate: "latest"},
		Transitions:  []*myce.AdmissionWaitSnapshot{{Predicate: "transition"}},
		HistoryBytes: 123,
	}
	history.Jobs[0].AttemptHistory[0].StagingTimings = &myce.StagingTimings{StartedAt: time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC), CacheHits: 1}
	history.Jobs[0].AttemptHistory[0].LaunchTimings = &myce.LaunchTimings{
		AssignmentReceivedAt: history.Jobs[0].AttemptHistory[0].StagingTimings.StartedAt,
		Phases:               []myce.LaunchPhaseTiming{{Phase: "custodian_setup", Seconds: 1.25}},
	}
	releaseState := "pending"
	history.Jobs[0].Cancellation = &myce.Cancellation{WillNotRun: true, Release: &releaseState}
	history.Jobs[0].CancellationScope = &myce.CancellationScope{
		Pieces:  []myce.CancellationPiece{{Key: "future", WillNotRun: true, Release: "not_applicable", Dependents: []string{"consumer"}}},
		Members: []myce.CancellationMember{{JobID: "consumer", State: "stopping", WillNotRun: true, Release: "pending"}},
	}
	snapshot.FileStore = &myce.FileStoreStatus{Store: "queue-file-store", UsedBytes: 13, FreeBytes: 40, ReclaimableBytes: 9}
	snapshot.JobsPage = &myce.StatusJobsPage{Total: 3, Returned: 1, Mode: "recent", NextBefore: "cursor"}

	var historyMode atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/live/") {
			r.URL.Path = strings.TrimPrefix(r.URL.Path, "/live")
			live.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/api/jobs/job/ledger" {
			if r.URL.Query().Get("after") != "2" || r.URL.Query().Get("high_water") != "5" || r.URL.Query().Get("limit") != "1" {
				t.Errorf("unexpected request %s", r.URL)
			}
			if r.Header.Get("Authorization") != "Bearer synthetic" {
				t.Error("missing auth")
			}
			io.WriteString(w, `{"job_id":"job","complete":true,"high_water":5,"next":3,"has_more":true,"entries":[{"sequence":3}]}`)
			return
		}
		if historyMode.Load() && strings.HasPrefix(r.URL.Path, "/api/jobs/") {
			if r.URL.Path != "/api/jobs/12345678" {
				t.Errorf("unexpected API path %s", r.URL.Path)
			}
			_ = json.NewEncoder(w).Encode(history.Jobs[0])
			return
		}
		if strings.HasPrefix(r.URL.Path, "/api/jobs/") {
			_ = json.NewEncoder(w).Encode(snapshot.Jobs[0])
			return
		}
		_ = json.NewEncoder(w).Encode(snapshot)
	}))
	defer server.Close()
	t.Setenv("MYCE_TOKEN", "test")
	out := captureJoiningOutput(t, func() error { return run([]string{"status", "--queue", server.URL, "--json"}) })
	var got myce.Snapshot
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatal(err, out)
	}
	if len(got.Machines) != 1 || got.Machines[0].HostAvailableMemoryGB != 3 || got.Machines[0].HostMemoryInUseGB != 1 || got.Jobs[0].DiagnosticCode != "host_memory_headroom" {
		t.Fatal(out)
	}
	out = captureJoiningOutput(t, func() error { return run([]string{"status", "--queue", server.URL, "12345678", "--json"}) })
	var job myce.Job
	if err := json.Unmarshal([]byte(out), &job); err != nil || job.ID != snapshot.Jobs[0].ID {
		t.Fatal(err, out)
	}
	historyMode.Store(true)
	compactJSON := captureJoiningOutput(t, func() error {
		return run([]string{"status", "12345678", "--json", "--queue", server.URL})
	})
	if err := json.Unmarshal([]byte(compactJSON), &job); err != nil || job.AdmissionWait == nil ||
		job.AdmissionWait.First == nil || job.AdmissionWait.Latest == nil || job.AdmissionWait.HistoryBytes != 123 ||
		len(job.AdmissionWait.Transitions) != 0 || len(job.AttemptHistory) != 2 {
		t.Fatalf("unexpected current job evidence: %v %s", err, compactJSON)
	}
	out = captureJoiningOutput(t, func() error { return run([]string{"status", "--history", "--queue", server.URL, "12345678"}) })
	for _, evidence := range []string{out, captureJoiningOutput(t, func() error {
		return run([]string{"status", "--history", "--json", "--queue", server.URL, "12345678"})
	})} {
		var job myce.Job
		if err := json.Unmarshal([]byte(evidence), &job); err != nil || job.ID != history.Jobs[0].ID || len(job.AttemptHistory) != 2 {
			t.Fatalf("wrong job history: %s (%v)", evidence, err)
		}
		first, second := job.AttemptHistory[0], job.AttemptHistory[1]
		if !first.OperatorStop || first.State != "queued" || first.ExecutionCause == nil ||
			first.ExecutionCause.Predicate != "native_workdir_containment" ||
			second.ExecutionCause == nil || second.ExecutionCause.ExitCode == nil || *second.ExecutionCause.ExitCode != 1 {
			t.Fatal("status history lost attempt outcomes", evidence)
		}
		if first.StagingTimings == nil || first.StagingTimings.CacheHits != 1 {
			t.Fatal("status history lost staging evidence", evidence)
		}
		if e := job.AdmissionWait; e == nil || len(e.Transitions) != 1 || e.Transitions[0].Predicate != "transition" {
			t.Fatal("status history lost admission transitions", evidence)
		}
		if launch := first.LaunchTimings; launch == nil || len(launch.Phases) != 1 ||
			launch.Phases[0].Phase != "custodian_setup" || launch.Phases[0].Seconds != 1.25 {
			t.Fatal("status history lost launch evidence", evidence)
		}
		if c := job.Cancellation; c == nil || !c.WillNotRun || c.Release == nil || *c.Release != "pending" {
			t.Fatal("status history lost cancellation acknowledgement", evidence)
		}
		if scope := job.CancellationScope; scope == nil || len(scope.Pieces) != 1 || len(scope.Members) != 1 ||
			scope.Pieces[0].Key != "future" || scope.Pieces[0].Release != "not_applicable" ||
			scope.Members[0].JobID != "consumer" || scope.Members[0].Release != "pending" {
			t.Fatal("status history lost cancellation scope", evidence)
		}
	}

	{
		output, _, err := captureUsageOutput(t, []string{"ledger", "job", "--queue", server.URL, "--token", "synthetic", "--after", "2", "--high-water", "5", "--limit", "1"})
		if err != nil {
			t.Fatal(err)
		}
		var page struct {
			JobID   string `json:"job_id"`
			Next    int    `json:"next"`
			HasMore bool   `json:"has_more"`
		}
		if err = json.Unmarshal([]byte(output), &page); err != nil || page.JobID != "job" || page.Next != 3 || !page.HasMore {
			t.Fatal("bad ledger output", page, err)
		}
	}
	{
		snapshot, err := status(context.Background(), myce.Client{URL: server.URL + "/live", Token: "test-only"})
		if err != nil {
			t.Fatal(err)
		}
		if snapshot.QueueRelease != myce.CurrentRelease() || len(snapshot.Machines) != 1 || snapshot.Machines[0].Release == nil || *snapshot.Machines[0].Release != release {
			t.Fatalf("running releases missing from API: %+v", snapshot)
		}
		out, _, err := captureUsageOutput(t, []string{"status", "--queue", server.URL + "/live", "--token", "test-only"})
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"queue release: " + myce.CurrentRelease().Version + " (" + myce.CurrentRelease().Commit + ")", "; release v1.2.3\n"} {
			if !strings.Contains(out, want) {
				t.Errorf("status missing %q: %s", want, out)
			}
		}
	}
}

func TestStatusSectionsAndHistoryFlags(t *testing.T) {
	var queries []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		queries = append(queries, r.URL.RawQuery)
		io.WriteString(w, `{"jobs":[],"machines":[{"host_health":{"history":[{},{}],"baseline":[{}]},"devices":[{"fault_evidence":[{}]}]}],"work_curves":[{}],"efficiency":{"jobs":[{}],"projects":[{}],"programs":[{}],"predictions":[{}],"wasted_attempts":[{}]}}`)
	}))
	defer server.Close()
	for i, flags := range [][]string{{"--sections", "work,storage", "--jobs", "all", "--limit", "3", "--before", "cursor"}, {"--history"}, {"--full"}, {"--sections", "work", "--section-detail"}} {
		args := append([]string{"status", "--queue", server.URL, "--token", "synthetic", "--json"}, flags...)
		out, _, err := captureUsageOutput(t, args)
		var got myce.Snapshot
		if err != nil || json.Unmarshal([]byte(out), &got) != nil {
			t.Fatal("status flags lost stdout JSON", err, out)
		}
		health := got.Machines[0].HostHealth
		if i == 0 {
			if len(got.WorkCurves) != 0 || len(got.Efficiency.Jobs) != 0 || len(got.Efficiency.Programs) != 0 ||
				len(got.Efficiency.Predictions) != 0 || len(got.Efficiency.Wasted) != 0 || len(got.Efficiency.Projects) != 1 ||
				len(health.History) != 1 || len(health.Baseline) != 0 || len(got.Machines[0].Devices[0].FaultEvidence) != 0 {
				t.Fatal("section summary lost current state or included retained evidence", out)
			}
		} else if len(got.WorkCurves) != 1 || len(got.Efficiency.Jobs) != 1 || len(health.History) != 2 ||
			len(got.Machines[0].Devices[0].FaultEvidence) != 1 {
			t.Fatal("explicit section detail lost retained evidence", out)
		}
	}
	first, _ := url.ParseQuery(queries[0])
	if first.Get("compact_evidence") != "true" || first.Get("sections") != "work,storage" || first.Get("jobs") != "all" || first.Get("limit") != "3" || first.Get("before") != "cursor" {
		t.Fatal(queries)
	}
	if queries[1] != "detail=full" || queries[2] != "" || queries[3] != "sections=work" {
		t.Fatal("history/full-ID semantics", queries)
	}
}

func TestStatusAttemptMemoryLimitAndKernelEvents(t *testing.T) {
	peak, resident := 2.13, 2.08
	j := myce.Job{ID: "job", State: "failed", AttemptHistory: []myce.AttemptOutcome{{Attempt: 2, Machine: "worker", Session: "session", State: "failed", OutOfMemory: true, ExecutionCause: &myce.RuntimeCause{Operation: "command", Class: "resource_limit"}}}, MemoryAttempts: []myce.AttemptMemoryFacts{{Attempt: 2, Machine: "worker", Session: "session", MemoryEnvelope: &myce.JobMemoryEnvelope{HostGB: 2.125}, MemoryPeak: &myce.AttemptMemoryPeak{CgroupGB: &peak, NonreclaimableGB: &resident, Events: &myce.MemoryEventCounts{Max: 43719, OOM: 1, OOMKill: 3, OOMGroupKill: 1}}}}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _ = json.NewEncoder(w).Encode(j) }))
	defer server.Close()
	t.Setenv("MYCE_TOKEN", "fixture")
	out := captureJoiningOutput(t, func() error { return run([]string{"status", "--history", "--queue", server.URL, "job"}) })
	var got myce.Job
	if err := json.Unmarshal([]byte(out), &got); err != nil || len(got.MemoryAttempts) != 1 || len(got.AttemptHistory) != 1 {
		t.Fatalf("lost memory evidence: %s (%v)", out, err)
	}
	facts, attempt := got.MemoryAttempts[0], got.AttemptHistory[0]
	if !attempt.OutOfMemory || attempt.ExecutionCause == nil || attempt.ExecutionCause.Class != "resource_limit" ||
		facts.MemoryEnvelope == nil || facts.MemoryEnvelope.HostGB != 2.125 || facts.MemoryPeak == nil ||
		facts.MemoryPeak.CgroupGB == nil || *facts.MemoryPeak.CgroupGB != peak ||
		facts.MemoryPeak.NonreclaimableGB == nil || *facts.MemoryPeak.NonreclaimableGB != resident ||
		facts.MemoryPeak.Events == nil || *facts.MemoryPeak.Events != *j.MemoryAttempts[0].MemoryPeak.Events {
		t.Fatal(out)
	}
}
