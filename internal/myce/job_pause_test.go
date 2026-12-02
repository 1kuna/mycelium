package myce

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"
)

func pauseForTest(t *testing.T, q *Queue, id string, until *time.Time) *Job {
	t.Helper()
	j, err := q.PauseJob(id, PauseJobRequest{Reason: "waiting for input review", Until: until})
	if err != nil {
		t.Fatal(err)
	}
	return j
}
func pauseError(t *testing.T, err error, code string) {
	t.Helper()
	var api *HTTPError
	if !errors.As(err, &api) || api.Status != 409 || api.Code != code {
		t.Fatalf("wanted %s conflict, got %v", code, err)
	}
}

func TestJobPauseHTTPAuthorizationAndErrors(t *testing.T) {
	q, _ := fixture(t)
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	j := submit(t, q, spec("experiment"))
	client := Client{URL: server.URL, Token: "wrong"}
	for _, action := range []string{"pause", "resume"} {
		err := client.Call(context.Background(), "POST", "/api/jobs/"+j.ID+"/"+action, PauseJobRequest{Reason: "review"}, nil)
		var api *HTTPError
		if !errors.As(err, &api) || api.Status != 401 || api.Code != "authentication_required" {
			t.Fatalf("%s bypassed authentication: %v", action, err)
		}
	}
	client.Token = "test"
	err := client.Call(context.Background(), "POST", "/api/jobs/"+j.ID+"/pause", PauseJobRequest{}, nil)
	var api *HTTPError
	if !errors.As(err, &api) || api.Status != 400 || api.Code != "job_pause_invalid" {
		t.Fatalf("lost pause validation error: %v", err)
	}
	paused := pauseForTest(t, q, j.ID, nil)
	err = client.Call(context.Background(), "POST", "/api/jobs/"+j.ID+"/resume", ResumeJobRequest{IfRevision: paused.PauseRevision + 1}, nil)
	pauseError(t, err, "job_pause_revision_conflict")
	if _, err := q.ResumeJob(j.ID, paused.PauseRevision); err != nil {
		t.Fatal(err)
	}
	assigned := check(t, q, machine("review-worker", "fake"), nil).Job
	if assigned == nil {
		t.Fatal("missing assignment")
	}
	for _, started := range []bool{false, true} {
		if started {
			if err := q.Started(result(assigned, true)); err != nil {
				t.Fatal(err)
			}
		}
		err := client.Call(context.Background(), "POST", "/api/jobs/"+j.ID+"/pause", PauseJobRequest{Reason: "review"}, nil)
		pauseError(t, err, "job_pause_conflict")
	}
}
func TestJobPauseResumeReopen(t *testing.T) {
	q, clock := fixture(t)
	s := spec("experiment")
	s.SubmissionKey = "keep-identity"
	if err := q.ConfigureFileStore(filepath.Join(t.TempDir(), "store"), 1<<20, true); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	client := Client{URL: server.URL, Token: "test"}
	path, ref := policyInput(t, "immutable input")
	if err := client.UploadFile(context.Background(), path, ref); err != nil {
		t.Fatal(err)
	}
	s.Files = FileManifest{"input": ref}
	first := submit(t, q, s)
	clock.Advance(time.Second)
	next := submit(t, q, spec("experiment"))
	until := clock.Now().Add(time.Hour)
	var paused Job
	if err := client.Call(context.Background(), "POST", "/api/jobs/"+first.ID+"/pause", PauseJobRequest{Reason: "review input", Until: &until}, &paused); err != nil {
		t.Fatal(err)
	}
	var observed Job
	if err := client.Call(context.Background(), "GET", "/api/jobs/"+first.ID, nil, &observed); err != nil || observed.State != "paused" || observed.Pause.Reason != "review input" || !observed.Pause.Until.Equal(until) {
		t.Fatalf("GET missing pause: %+v %v", observed.Pause, err)
	}
	server.Close()
	q = reopenCancellationQueue(t, q, clock)
	got := job(t, q, first.ID)
	if got.State != "paused" || got.PauseRevision != paused.PauseRevision || !got.Pause.Until.Equal(until) {
		t.Fatal("reopen lost pause", got)
	}
	replay := submit(t, q, s)
	if replay.ID != first.ID || replay.State != "paused" || !reflect.DeepEqual(replay.Spec, first.Spec) || replay.Queued != first.Queued || replay.Front != first.Front || replay.WaitingSince != first.WaitingSince || replay.Attempt != first.Attempt {
		t.Fatal("pause changed immutable submission/age", replay)
	}
	if got := check(t, q, machine("one", "fake"), nil).Job; got == nil || got.ID != next.ID {
		t.Fatal("paused job remained runnable", got)
	}
	resumed, err := q.ResumeJob(first.ID, paused.PauseRevision)
	if err != nil || resumed.State != "queued" || resumed.Pause != nil || resumed.Queued != first.Queued || resumed.WaitingSince != first.WaitingSince || resumed.Front != first.Front {
		t.Fatal("resume lost position", resumed, err)
	}
	q = reopenCancellationQueue(t, q, clock)
	if got := job(t, q, first.ID); got.State != "queued" || got.PauseRevision <= paused.PauseRevision {
		t.Fatal("reopen lost resume", got)
	}
	if got := check(t, q, machine("two", "fake"), nil).Job; got == nil || got.ID != first.ID {
		t.Fatal("resumed job not runnable", got)
	}
}

func TestJobPauseFencesRetainedAssignment(t *testing.T) {
	q, _ := fixture(t)
	worker := machine("worker", "fake")
	submit(t, q, spec("experiment"))
	run := check(t, q, worker, nil).Job
	if run == nil {
		t.Fatal("missing initial offer")
	}
	// Exercise the boundary checks independently of the state label. The
	// attempt still matches every identity check on a delayed worker RPC.
	if err := q.update(func() error {
		j := q.touchJob(run.ID)
		q.pauseJob(j, JobPause{Reason: "owner hold"})
		j.State = "running"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	launch := HostLaunch{Machine: run.Machine, Session: run.Session, Kind: "batch", Key: run.ID, Attempt: strconv.Itoa(run.Attempt)}
	if err := q.AuthorizeLaunch(launch); !errors.Is(err, ErrStale) {
		t.Fatalf("launch authorized with an active pause: %v", err)
	}
	if err := q.Started(result(run, true)); !errors.Is(err, ErrStale) {
		t.Fatalf("payload gate authorized with an active pause: %v", err)
	}
	if offer := check(t, q, worker, nil).Job; offer != nil {
		t.Fatalf("worker got a replay of the held assignment: %+v", offer)
	}
	if reply := check(t, q, worker, run); !reply.Stop || !reply.Kill {
		t.Fatalf("worker retained a held assignment: %+v", reply)
	}
	// A late cleanup retry must clear the attempt while preserving the pause.
	if err := q.update(func() error {
		j := q.touchJob(run.ID)
		q.requeue(j, "worker lost", false)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := job(t, q, run.ID); got.State != "paused" || got.PauseRevision != 1 || got.Reason != "owner hold" || got.Machine != "" || got.Session != "" || got.StartedAt != nil {
		t.Fatalf("retry lost pause or kept execution identity: %+v", got)
	}
}

func TestJobPauseExpiryStaleResumeAndCancel(t *testing.T) {
	q, clock := fixture(t)
	j := submit(t, q, spec("experiment"))
	until := clock.Now().Add(time.Minute)
	first := pauseForTest(t, q, j.ID, &until)
	clock.Advance(time.Minute - time.Nanosecond)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	if job(t, q, j.ID).State != "paused" {
		t.Fatal("expired early")
	}
	q = reopenCancellationQueue(t, q, clock)
	clock.Advance(time.Nanosecond)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	if job(t, q, j.ID).State != "queued" {
		t.Fatal("expiry did not resume")
	}
	second := pauseForTest(t, q, j.ID, nil)
	_, err := q.ResumeJob(j.ID, first.PauseRevision)
	pauseError(t, err, "job_pause_revision_conflict")
	if got := job(t, q, j.ID); got.State != "paused" || got.PauseRevision != second.PauseRevision {
		t.Fatal("stale resume cleared newer pause", got)
	}
	if err := q.Cancel(j.ID); err != nil {
		t.Fatal(err)
	}
	q = reopenCancellationQueue(t, q, clock)
	if got := job(t, q, j.ID); got.State != "cancelled" || !cancelled(got) {
		t.Fatal("paused cancellation lost", got)
	}
	_, err = q.ResumeJob(j.ID, second.PauseRevision)
	pauseError(t, err, "job_pause_revision_conflict")
}

func TestJobPauseRetainsStoredPressureHold(t *testing.T) {
	q, clock := fixture(t)
	j := submit(t, q, spec("experiment"))
	if err := q.update(func() error {
		// An older release wrote this durable, untimed system hold.
		q.pauseJob(q.s.Jobs[j.ID], JobPause{Reason: "prior memory stop", MemoryPressure: true})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	q = reopenCancellationQueue(t, q, clock)
	if offer := check(t, q, machine("worker", "fake"), nil).Job; offer != nil {
		t.Fatalf("stored pressure hold was offered: %+v", offer)
	}
	if got := job(t, q, j.ID); got.State != "paused" || got.PauseRevision != 1 {
		t.Fatalf("stored pressure hold changed: %+v", got)
	}
}

// A manual hold may quote a previous pressure-stop diagnostic verbatim.
func TestJobPauseAfterLossSurvivesWorkerReturn(t *testing.T) {
	q, clock := fixture(t)
	worker := machine("worker", "fake")
	submit(t, q, spec("experiment"))
	run := check(t, q, worker, nil).Job
	if run == nil {
		t.Fatal("missing initial offer")
	}
	if err := q.Started(result(run, true)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(LossAfter + time.Second)
	check(t, q, machine("peer", "cpu"), nil)
	if got := job(t, q, run.ID); got.State != "queued" || got.Losses != 1 || len(got.Copies) != 1 || !got.Copies[0].Recoverable {
		t.Fatalf("expected a lost execution eligible for recovery, got %+v", got)
	}
	// Recreate the older pressure-stop evidence the compatibility rule
	// matched. The reason passed to PauseJob remains owner-supplied.
	if err := q.update(func() error {
		j := q.touchJob(run.ID)
		j.AttemptHistory[0].PriorityStop = &PriorityPreemption{Cause: memoryPressureCause}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	reason := fmt.Sprintf("memory_capacity: attempt %d was stopped for memory_pressure while running alone; awaiting review", run.Attempt)
	paused, err := q.PauseJob(run.ID, PauseJobRequest{Reason: reason})
	if err != nil {
		t.Fatal(err)
	}
	q = reopenCancellationQueue(t, q, clock)
	report := AttemptReport{Execution: runExecution(run), Session: run.Session, Started: true}
	reply, err := q.CheckinKeyed(Checkin{Machine: worker, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{report}})
	if err != nil || len(reply.Attempts) != 1 || reply.Attempts[0].Job != nil || !reply.Attempts[0].Stop || !reply.Attempts[0].Kill || reply.Attempts[0].Execution != report.Execution {
		t.Fatalf("returning worker did not receive exact stop: %+v, %v", reply, err)
	}
	if offer := check(t, q, worker, nil).Job; offer != nil {
		t.Fatalf("paused job was offered: %+v", offer)
	}
	if got := job(t, q, run.ID); got.State != "paused" || got.PauseRevision != paused.PauseRevision || got.Reason != reason || got.Attempt != run.Attempt {
		t.Fatalf("worker return changed the owner pause: %+v", got)
	}
	released := result(run, false)
	released.ReleaseOnly = true
	if err := q.Complete(released); err != nil {
		t.Fatal(err)
	}
	if _, err := q.ResumeJob(run.ID, paused.PauseRevision); err != nil {
		t.Fatal(err)
	}
	if next := check(t, q, worker, nil).Job; next == nil || next.ID != run.ID || next.Attempt <= run.Attempt {
		t.Fatalf("resume did not issue a fresh attempt: %+v", next)
	}
}

// Fenced job control was removed (MY-69). Its routes, and control_generation
// on /pause and /resume with any value, get a typed refusal without a write.
func TestJobPauseRefusesRemovedFencedControl(t *testing.T) {
	q, _ := fixture(t)
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	client := Client{URL: server.URL, Token: "test"}
	s := spec("experiment")
	s.SubmissionKey = "held"
	j := submit(t, q, s)
	held := pauseForTest(t, q, j.ID, nil)
	pause := func(generation any) map[string]any {
		return map[string]any{"project": s.Project, "reason": "hold", "if_attempt": 0, "control_generation": generation}
	}
	resume := func(generation any) map[string]any {
		return map[string]any{"if_revision": held.PauseRevision, "control_generation": generation}
	}
	for _, tc := range []struct {
		path string
		body any
	}{
		{"/api/jobs/" + j.ID + "/control/pause", pause(7)},
		{"/api/jobs/" + j.ID + "/control/resume", resume(7)},
		{"/api/jobs/control/cancel-by-key", map[string]any{"project": s.Project, "submission_key": s.SubmissionKey}},
		{"/api/jobs/" + j.ID + "/pause", pause(0)},
		{"/api/jobs/" + j.ID + "/pause", pause(nil)},
		{"/api/jobs/" + j.ID + "/pause", pause(7)},
		{"/api/jobs/" + j.ID + "/resume", resume(0)},
		{"/api/jobs/" + j.ID + "/resume", resume(nil)},
		{"/api/jobs/" + j.ID + "/resume", resume(7)},
	} {
		err := client.Call(t.Context(), "POST", tc.path, tc.body, nil)
		var api *HTTPError
		if !errors.As(err, &api) || api.Status != 410 || api.Code != "fenced_control_removed" {
			t.Fatalf("%s %v: want 410 fenced_control_removed, got %v", tc.path, tc.body, err)
		}
		if got := job(t, q, j.ID); got.State != "paused" || got.PauseRevision != held.PauseRevision || got.Reason != held.Reason || cancelled(got) {
			t.Fatalf("%s %v changed the hold: %+v", tc.path, tc.body, got)
		}
	}
}
