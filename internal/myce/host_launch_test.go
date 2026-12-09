package myce

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLaunchConflictAttribution(t *testing.T) {
	q, _ := fixture(t)
	m := m3Machine() // A device setup on card 0 needs only that card (#2832).
	check(t, q, m, nil)
	demand := submit(t, q, sharedSpec("experiment", 1))
	var launch, stopped HostLaunch
	if err := q.update(func() error {
		worker := q.s.Machines[m.ID]
		launch = q.issuePreparationFor(allocationMachine(worker, []string{"0"}), "recipe", demand)
		launch.Backend, launch.SetupDevice, q.s.HostReleases = "fake", "0", map[string]HostRelease{"sibling": {Machine: m.ID, Session: m.Session, Job: "sibling", Attempt: 1, Device: "1"}}
		q.s.PreparationPlans[launch.Attempt] = launch
		stopped = q.issuePreparationFor(worker, "stopped-recipe", nil)
		q.stopPreparation(&stopped, &PriorityPreemption{})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(API{q, "test"}.Handler())
	defer server.Close()
	client := Client{URL: server.URL, Token: "test"}
	logs := &launchLogWriter{q: q, t: t}
	old := log.Writer()
	log.SetOutput(logs)
	defer log.SetOutput(old)
	call := func(l HostLaunch) error {
		return client.Call(t.Context(), http.MethodPost, "/api/workers/launch", l, nil)
	}

	// A healthy preparation can pass the gate repeatedly as its build runs.
	for range 2 {
		if err := call(launch); err != nil {
			t.Fatal(err)
		}
	}
	if strings.Contains(logs.String(), "event=launch_rejected") {
		t.Fatal("healthy authorization logged a conflict")
	}

	missing, mismatched, malformed := launch, launch, launch
	missing.Attempt = ID()
	mismatched.Key = "private-recipe-name"
	malformed.Attempt = "private-path/with-newline\n"
	batch := HostLaunch{Machine: m.ID, Session: m.Session, Kind: "batch", Key: ID(), Attempt: "17"}
	for _, test := range []struct {
		launch                      HostLaunch
		fence, reason, job, attempt string
	}{
		{missing, "preparation_custody", "attempt_missing", "", missing.Attempt},
		{stopped, "preparation_custody", "priority_stop", "", stopped.Attempt},
		{mismatched, "preparation_custody", "identity_mismatch", "", mismatched.Attempt},
		{malformed, "preparation_custody", "attempt_missing", "", ""},
		{batch, "attempt_custody", "attempt_custody", batch.Key, batch.Attempt},
	} {
		t.Run(test.reason, func(t *testing.T) {
			logs.Reset()
			err := call(test.launch)
			var response *HTTPError
			if !errors.As(err, &response) || response.Status != http.StatusConflict || response.Code != "request_stale" {
				t.Fatalf("expected a stale launch conflict, got %v", err)
			}
			identity := fmt.Sprintf("job=%q attempt=%q reason=%s", test.job, test.attempt, test.reason)
			if !strings.Contains(response.Message, identity) || strings.Contains(response.Message, "private-") {
				t.Errorf("response missing safe attribution: %q, want %q", response.Message, identity)
			}
			output := logs.String()
			want := fmt.Sprintf("event=launch_rejected fence=%s status=409 kind=%s %s", test.fence, test.launch.Kind, identity)
			if strings.Count(output, "event=launch_rejected") != 1 || !strings.Contains(output, want) || strings.Contains(output, "private-") {
				t.Errorf("queue log missing safe attribution: %s", output)
			}
			for line := range strings.SplitSeq(output, "\n") {
				if strings.Contains(line, "status=409") && !strings.Contains(line, identity) {
					t.Errorf("unattributed launch conflict: %s", line)
				}
			}
			if test.launch.Kind == "batch" && (response.Cause == nil || response.Cause.LaunchRefusal != launchRPCStale) {
				t.Errorf("stale batch lost its refusal boundary: %+v", response.Cause)
			}
		})
	}
}

func TestNativeLaunchConflictAttribution(t *testing.T) {
	q, _ := fixture(t)
	m := machine("worker", "fake")
	submit(t, q, spec("experiment"))
	j := check(t, q, m, nil).Job
	if j == nil {
		t.Fatal("missing assignment")
	}
	request := workerLaunchRequest{
		HostLaunch: HostLaunch{Machine: m.ID, Session: m.Session, Kind: "batch", Key: j.ID, Attempt: fmt.Sprint(j.Attempt)},
		Custody:    &nativeLaunchCustody{ProcessID: "process", CustodyID: "generation", Phase: "reserved"},
	}
	server := httptest.NewServer(API{q, "test"}.Handler())
	defer server.Close()
	client := Client{URL: server.URL, Token: "test"}
	call := func() error {
		return client.Call(t.Context(), http.MethodPost, "/api/workers/launch", request, nil)
	}
	for range 2 {
		if err := call(); err != nil {
			t.Fatal(err)
		}
	}
	// The same custody generation cannot bind to another process.
	request.Custody.ProcessID = "different-process"
	var response *HTTPError
	err := call()
	want := fmt.Sprintf("job=%q attempt=%q reason=native_custody", j.ID, request.Attempt)
	if !errors.As(err, &response) || response.Status != http.StatusConflict || response.Code != "request_stale" || !strings.Contains(response.Message, want) {
		t.Fatalf("expected native custody conflict %q, got %v", want, err)
	}
}
