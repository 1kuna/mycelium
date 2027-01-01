package core

import (
	"bytes"
	"cmp"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	buildenv "mycelium/v7/env"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

func code(err error) string {
	var api *contract.APIError
	if errors.As(err, &api) {
		return api.Code
	}
	if errors.Is(err, contract.ErrStale) {
		return contract.CodeRequestStale
	}
	if err != nil {
		return err.Error()
	}
	return ""
}

func TestAttachNotify(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	e.cfg.FileRetention = time.Hour
	e.reopen()
	var q contract.Queue = e.q
	restart := func() {
		e.reopen()
		q = e.q
	}
	req := contract.AttachNotifyRequest{Project: "p", Target: "done"}
	receiver := contract.Receiver{URL: "https://example.invalid/hook"}
	must(t, q.SetReceiver(ctx, "other", "done", receiver))
	s := spec("true")
	s.SubmissionKey = "key"
	submit := func() contract.Job {
		j, err := q.Submit(ctx, contract.SubmitRequest{Spec: s})
		must(t, err)
		return j
	}
	j := submit()
	check := func(r contract.AttachNotifyRequest, want string) {
		t.Helper()
		id, err := q.AttachNotify(ctx, j.ID, r)
		if code(err) != want || want == "" && id != "job-completion/"+j.ID {
			t.Fatalf("attach %v: %s %v, want %s", r, id, err, want)
		}
	}
	check(contract.AttachNotifyRequest{Project: "other", Target: "done"}, "job_project_mismatch")
	check(req, contract.CodeCompletionTargetUnregistered)
	must(t, q.SetReceiver(ctx, "p", "done", contract.Receiver{URL: receiver.URL, Event: contract.EventSubmitted}))
	check(req, contract.CodeCompletionTargetUnregistered)
	must(t, q.SetReceiver(ctx, "p", "done", receiver))
	for _, late := range []bool{false, true} {
		if late {
			s.SubmissionKey = "late"
			j = submit()
		} else {
			check(req, "")
		}
		restart()
		_, err := q.Cancel(ctx, j.ID)
		must(t, err)
		check(req, "")
		check(contract.AttachNotifyRequest{Project: "p", Target: "different"}, "completion_target_conflict")
		restart()
		if replay := submit(); replay.ID != j.ID {
			t.Fatal("key replay reran job")
		}
		heads, _, err := q.CompletionHeads(ctx, e.clock.Now())
		must(t, err)
		if len(heads) != 1 || heads[0].Payload.ID != "job-completion/"+j.ID || heads[0].ReceiverName != "done" {
			t.Fatalf("delivery: %+v", heads)
		}
		must(t, q.RecordCompletionDelivery(ctx, j.ID, contract.WebhookOutcome{Delivered: true}))
		check(req, "")
		heads, _, err = q.CompletionHeads(ctx, e.clock.Now())
		must(t, err)
		if len(heads) != 0 {
			t.Fatal("reattach rearmed acknowledgement")
		}
	}
	s.SubmissionKey, s.Supersedes = "replace-acknowledged", j.ID
	submit()
	check(req, "")
	s.SubmissionKey, s.Supersedes = "original", ""
	j = submit()
	s.SubmissionKey, s.Supersedes = "replacement", j.ID
	submit()
	restart()
	check(contract.AttachNotifyRequest{Project: "other", Target: "done"}, "job_project_mismatch")
	check(req, "completion_superseded")
	s.Supersedes = ""
	s.SubmissionKey = "expired"
	j = submit()
	_, err := q.Cancel(ctx, j.ID)
	must(t, err)
	e.clock.Advance(e.cfg.FileRetention)
	check(req, contract.CodeResultExpired)
}

func TestAttachNotifyDuringFinish(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	must(t, e.q.SetReceiver(e.ctx, "p", "done", contract.Receiver{URL: "https://example.invalid/hook"}))
	j := e.submit(spec("true"))
	ref := e.start("m", "s")
	result := make(chan error, 1)
	go func() { result <- e.complete("m", "s", ref, true, "", nil) }()
	_, err := e.q.AttachNotify(e.ctx, j.ID, contract.AttachNotifyRequest{Project: "p", Target: "done"})
	must(t, <-result)
	must(t, err)
	heads, _, err := e.q.CompletionHeads(e.ctx, e.clock.Now())
	must(t, err)
	if len(heads) != 1 || heads[0].Payload.JobID != j.ID || heads[0].Payload.State != "succeeded" {
		t.Fatalf("delivery: %+v", heads)
	}
}

func TestWaitAndCompletionPointToRetainedFailure(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.blobs.add(ref(7))
	s := spec("render")
	s.KeepOnFailure = []contract.KeepFile{{Path: "diagnostic.txt"}}
	j := e.submit(s)
	attempt := e.start("m", "s")
	exit := 1
	must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: attempt, Machine: "m", Session: "s",
		ExitCode: &exit, Released: true, Run: time.Minute, Kept: contract.FileManifest{"diagnostic.txt": ref(7)}}))
	must(t, e.q.SetReceiver(e.ctx, "p", "done", contract.Receiver{URL: "https://example.invalid/hook"}))
	_, err := e.q.AttachNotify(e.ctx, j.ID, contract.AttachNotifyRequest{Project: "p", Target: "done"})
	must(t, err)
	// A declaration alone does not prove a file was retained.
	empty := e.submit(s)
	must(t, e.complete("m", "s", e.start("m", "s"), false, "", nil))
	e.reopen()
	want := e.job(j.ID).KeptFileAction()
	if want == "" {
		t.Fatal("expected retained failure evidence")
	}
	req := contract.WaitRequest{IDs: []string{empty.ID, j.ID}}
	w, err := e.q.Wait(t.Context(), req)
	must(t, err)
	heads, _, err := e.q.CompletionHeads(t.Context(), e.clock.Now())
	must(t, err)
	if len(heads) != 1 || heads[0].Payload.Next != want || w.Jobs[1].Next != want || strings.Contains(w.Jobs[0].Next, "--attempt") {
		t.Errorf("wait %+v, heads %+v, want %q only for %s", w.Jobs, heads, want, j.ID)
	}
	e.clock.Advance(e.cfg.FileRetention + time.Second)
	w, err = e.q.Wait(t.Context(), req)
	must(t, err)
	if strings.Contains(w.Jobs[1].Next, "--attempt") {
		t.Errorf("offered expired files: %+v", w.Jobs[1])
	}
}

func TestConcurrentKeyedSubmitCommitsOneJob(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	// Both requests must pass the first lookup before either can commit.
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	e.q.cfg.CheckInputs = func(ctx context.Context, _ contract.Spec) []error {
		entered <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return []error{ctx.Err()}
		}
	}
	s := spec("echo", "concurrent")
	s.SubmissionKey = "same-key"
	type result struct {
		job contract.Job
		err error
	}
	replies := make(chan result, 2)
	for range 2 {
		go func() {
			j, err := e.q.Submit(ctx, contract.SubmitRequest{Spec: s})
			replies <- result{j, err}
		}()
	}
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("submissions did not reach preflight together")
		}
	}
	close(release)
	a, b := <-replies, <-replies
	if a.err != nil || b.err != nil || a.job.ID == "" || a.job.ID != b.job.ID {
		t.Fatalf("submission replies: %q (%v) and %q (%v)", a.job.ID, a.err, b.job.ID, b.err)
	}
	if err := e.q.db.Read(func(tx *store.Tx) error {
		n, err := tx.Count(store.Jobs, "")
		if err == nil && n != 1 {
			t.Errorf("concurrent submissions left %d durable jobs", n)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestKeyedReplayRetriesUnavailableBinding(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("echo")
	s.SubmissionKey = "lost-reply"
	first := e.submit(s) // committed, but the submitter lost this reply
	opts := api.Options{Token: "fixture"}
	old := api.Handler(e.q, e.blobs, opts)
	e.reopen()
	current := api.Handler(e.q, e.blobs, opts)
	// The first replay hits the old queue after its read pool closed.
	// The client must recover against the new queue with the original key.
	var posts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && posts.Add(1) == 1 {
			reply := httptest.NewRecorder()
			old.ServeHTTP(reply, r)
			if reply.Code != http.StatusServiceUnavailable || reply.Header().Get("X-Myce-Error-Code") != "submission_unavailable" {
				t.Errorf("unavailable binding returned %d %s", reply.Code, reply.Body)
			}
			w.WriteHeader(reply.Code)
			_, _ = reply.Body.WriteTo(w)
			return
		}
		current.ServeHTTP(w, r)
	}))
	defer srv.Close()
	c, err := client.New(client.Config{Queue: srv.URL, Token: opts.Token})
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := c.Submit(t.Context(), s, "")
	if err != nil || replayed.ID != first.ID || posts.Load() != 2 {
		t.Fatalf("replayed %q, want %q after two posts, got %d: %v", replayed.ID, first.ID, posts.Load(), err)
	}
	seq := e.q.db.Seq()
	lookup := contract.SubmissionLookup{Project: s.Project, Key: s.SubmissionKey, Fingerprint: contract.SubmissionFingerprint(s)}
	if got, err := c.SubmissionJob(t.Context(), lookup); err != nil || got.ID != first.ID {
		t.Fatalf("lost reply lookup: %q, %v", got.ID, err)
	}
	lookup.Fingerprint = strings.Repeat("a", 64)
	if _, err := c.SubmissionJob(t.Context(), lookup); code(err) != contract.CodeSubmissionConflict {
		t.Fatalf("different spec under same key: %v", err)
	}
	lookup.Key = "missing"
	if _, err := c.SubmissionJob(t.Context(), lookup); code(err) != contract.CodeJobUnknown {
		t.Fatalf("absent submission: %v", err)
	}
	if e.q.db.Seq() != seq {
		t.Fatal("lookup changed durable state")
	}
	e.reopen()
	if err := e.q.db.Read(func(tx *store.Tx) error {
		n, err := tx.Count(store.Jobs, "")
		if err == nil && n != 1 {
			t.Errorf("replay left %d durable jobs", n)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if again := e.submit(s); again.ID != first.ID {
		t.Fatalf("reopen rebound the key to %s", again.ID)
	}
}

func TestInvalidSubmissionNeverRebinds(t *testing.T) {
	t.Parallel()
	checkInvalidSubmission(t, "/api/jobs", func(s contract.Spec) any { return s })
}

func TestCancelKeyNeverReservesAnUnreadableBinding(t *testing.T) {
	t.Parallel()
	checkInvalidSubmission(t, "/api/jobs/cancel", func(s contract.Spec) any {
		return map[string]string{"project": s.Project, "submission_key": s.SubmissionKey}
	})
}

func checkInvalidSubmission(t *testing.T, path string, body func(contract.Spec) any) {
	t.Helper()
	e := newEnv(t)
	s := spec("echo")
	s.SubmissionKey = "key"
	payload, err := json.Marshal(body(s))
	if err != nil {
		t.Fatal(err)
	}
	original := e.submit(s)
	other := e.submit(spec("sleep", "100"))
	binding := store.Submission{Project: s.Project, Key: s.SubmissionKey, Fingerprint: contract.SubmissionFingerprint(s)}
	missing, wrong := binding, binding
	missing.Job = original.ID[:6] // a prefix is never a binding
	wrong.Job = other.ID
	for name, row := range map[string]any{
		"undecodable":          "invalid",
		"no cancellation time": binding,
		"missing job":          missing,
		"another job":          wrong,
	} {
		t.Run(name, func(t *testing.T) {
			if err := e.q.write(func(tx *store.Tx) error {
				return tx.Put(store.Submissions, store.SubmissionID(s.Project, s.SubmissionKey), row)
			}); err != nil {
				t.Fatal(err)
			}
			e.reopen()
			seq := e.q.db.Seq()
			req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(payload))
			req.Header.Set("Authorization", "Bearer fixture")
			reply := httptest.NewRecorder()
			api.Handler(e.q, e.blobs, api.Options{Token: "fixture"}).ServeHTTP(reply, req)
			if reply.Code != http.StatusInternalServerError || reply.Header().Get("X-Myce-Error-Code") != "request_failed" {
				t.Errorf("invalid binding should fail without a retry, got %d %s", reply.Code, reply.Body)
			}
			e.reopen()
			if e.q.db.Seq() != seq || e.job(original.ID).State != contract.StateQueued || e.job(other.ID).State != contract.StateQueued {
				t.Fatal("invalid binding changed durable queue state")
			}
		})
	}
}

func TestCancelResolvesOnlyAnExactOrUniqueJob(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	other := e.submit(spec("continue"))
	if err := e.q.write(func(tx *store.Tx) error {
		for _, id := range []string{"job", "job-long"} {
			if err := tx.PutJob(&store.Job{ID: id, Spec: spec("done"), State: contract.StateSucceeded, FinishedAt: &t0}); err != nil {
				return err
			}
		}
		return tx.Put(store.Jobs, "bad", store.Job{ID: other.ID}, "p", 0, 0)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.q.Cancel(e.ctx, "jo"); code(err) != contract.CodeJobAmbiguous {
		t.Fatalf("ambiguous prefix: %v", err)
	}
	for input, want := range map[string]string{"job": "job", "job-l": "job-long"} {
		if c, err := e.q.Cancel(e.ctx, input); err != nil || c.JobID == nil || *c.JobID != want {
			t.Fatalf("cancel %q: %+v %v", input, c, err)
		}
	}
	if _, err := e.q.Cancel(e.ctx, "bad"); err == nil || e.job(other.ID).State != contract.StateQueued {
		t.Fatal("a mismatched job row redirected cancellation")
	}
}

func TestCancelRouteChecksProjectAndKeepsLegacyRequests(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("continue"))
	e.start("m1", "s1")
	before := e.job(j.ID)
	handler := api.Handler(e.q, e.blobs, api.Options{Token: "fixture"})
	cancel := func(id, scope string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/jobs/"+id+"/cancel"+scope, nil)
		req.Header.Set("Authorization", "Bearer fixture")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w
	}
	if w := cancel(j.ID, "?project=other"); w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "job_project_mismatch") {
		t.Fatalf("wrong project got %d %s", w.Code, w.Body)
	}
	if got := e.job(j.ID); got.State != contract.StateRunning || got.Revision != before.Revision {
		t.Fatalf("refused request changed the running job: %+v", got)
	}
	if w := cancel(j.ID, "?project=p"); w.Code != http.StatusOK {
		t.Fatalf("own project got %d %s", w.Code, w.Body)
	}
	legacy := e.submit(spec("legacy"))
	if w := cancel(legacy.ID, ""); w.Code != http.StatusOK || e.job(legacy.ID).State != contract.StateCancelled {
		t.Fatalf("legacy request got %d %s", w.Code, w.Body)
	}
}

func TestLateStandaloneWriteFailureDoesNotPublish(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	job := e.submit(spec("run"))
	id := store.AttemptID(e.start("m1", "s1"))
	q := e.q
	q.mu.Lock()
	defer q.mu.Unlock()
	base, revision := q.db.Seq(), q.jobs[job.ID].Revision
	var notifications atomic.Int32
	q.db.Subscribe(func(store.Commit) { notifications.Add(1) })
	fault := errors.New("late write failure")
	err := q.tx(func(w *txn) error {
		q.cancel(w, w.job(job.ID), "cancel requested")
		w.extra = append(w.extra, func(tx *store.Tx) error {
			j, err := tx.Job(job.ID)
			if err != nil || j == nil || j.CancelledAt == nil {
				t.Fatalf("missing staged cancellation: %v", err)
			}
			var a store.Attempt
			if _, err := tx.Get(store.Attempts, id, &a); err != nil || a.Stop == nil {
				t.Fatalf("missing staged stop: %v", err)
			}
			return fault
		})
		return nil
	})
	if !errors.Is(err, fault) {
		t.Fatalf("late write error: %v", err)
	}
	if q.jobs[job.ID].Revision != revision || q.jobs[job.ID].CancelledAt != nil || q.attempts[id].Stop != nil {
		t.Fatal("failed standalone write changed live memory")
	}
	if q.db.Seq() != base || q.storedJob(job.ID).CancelledAt != nil || notifications.Load() != 0 {
		t.Fatal("failed standalone write committed or notified subscribers")
	}
}

func TestCheckinDuringStandaloneCommit(t *testing.T) {
	t.Parallel()
	for _, rollback := range []bool{false, true} {
		t.Run(fmt.Sprintf("rollback=%t", rollback), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { checkinDuringCommit(t, rollback) })
		})
	}
}

func checkinDuringCommit(t *testing.T, rollback bool) {
	e := newEnv(t)
	j := e.submit(spec("run"))
	ref := e.start("m1", "s1")
	e.submit(spec("other"))
	other := e.start("m3", "s3")
	q := e.q
	synctest.Wait()
	base := q.db.Seq()
	resume := make(chan struct{})
	fault := errors.New("roll back staged cancellation")
	var writeErr, registerErr, sweepErr error
	go func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		writeErr = q.tx(func(w *txn) error {
			q.cancel(w, w.job(j.ID), cancelRequested)
			w.extra = append(w.extra, func(*store.Tx) error {
				<-resume
				if rollback {
					return fault
				}
				return nil
			})
			return nil
		})
	}()
	synctest.Wait()
	var view contract.View
	var viewErr error
	go func() { view, viewErr = q.View(e.ctx) }()
	synctest.Wait()
	if viewErr != nil || view.Seq != base || len(view.Jobs) != 2 {
		t.Errorf("view before commit: cursor %d jobs %v error %v", view.Seq, view.Jobs, viewErr)
	}

	// The sweep arrived first. Registration needs the next durable turn,
	// but neither waiter should obstruct an unrelated worker's report.
	var sweepSeq uint64
	go func() {
		sweepSeq, sweepErr = q.maintenance().Write(func(tx *store.Tx) error {
			return tx.Put(store.Settings, "sweep", 1)
		})
	}()
	synctest.Wait()
	var registered contract.CheckinReply
	go func() {
		registered, registerErr = q.Checkin(e.ctx, contract.Checkin{Machine: "m2", Session: "s2", Inventory: &inventory})
	}()
	synctest.Wait()
	e.clock.Advance(time.Second)
	r := running(other)
	r.ApplicationProgress = &contract.ProgressReport{Completed: 2, Total: 5, UpdatedAt: e.clock.Now()}
	missing := contract.AttemptRef{Job: "no-such-job", Attempt: 1}
	beforeHeartbeat := q.placementVersion.Load()
	var beat contract.CheckinReply
	var beatErr error
	go func() {
		beat, beatErr = q.Checkin(e.ctx, contract.Checkin{Machine: "m3", Session: "s3", Attempts: []contract.AttemptReport{r, running(missing)}})
	}()
	var affected contract.CheckinReply
	var affectedErr error
	go func() {
		affected, affectedErr = q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Attempts: []contract.AttemptReport{running(ref)}})
	}()
	synctest.Wait()
	if q.placementVersion.Load() == beforeHeartbeat {
		t.Error("volatile worker sample left idle release advice current")
	}
	if affected.Period != 0 {
		t.Error("answered before cancellation settled")
	}
	if beatErr != nil || len(beat.Directives) != 0 || !slices.Equal(beat.Stale, []contract.AttemptRef{missing}) ||
		beat.Period != busyPeriod || registered.Period != 0 || sweepSeq != 0 {
		t.Errorf("before commit: heartbeat %+v %v, registration %+v, sweep %d", beat, beatErr, registered, sweepSeq)
	}
	close(resume)
	synctest.Wait()
	if rollback && !errors.Is(writeErr, fault) || !rollback && writeErr != nil {
		t.Fatalf("write: %v", writeErr)
	}
	if affectedErr != nil || affected.Period == 0 || (find(affected, contract.ActStop) != nil) == rollback {
		t.Fatalf("report during cancellation: %+v %v", affected, affectedErr)
	}
	want := base + 2 // registration, then sweep
	if !rollback {
		want++
	}
	if registerErr != nil || registered.Period != busyPeriod || sweepErr != nil || sweepSeq != want {
		t.Fatalf("registration %+v %v, sweep %d want %d: %v", registered, registerErr, sweepSeq, want, sweepErr)
	}
	progress := q.attempts[store.AttemptID(other)].App
	if progress == nil || progress.Completed != 2 || !q.machines["m3"].lastSeen.Equal(e.clock.Now()) {
		t.Fatal("writer overwrote heartbeat")
	}
	e.reopen()
	if e.q.db.Seq() != want || e.q.machines["m2"] == nil || (find(e.checkin("m1", "s1", running(ref)), contract.ActStop) != nil) == rollback {
		t.Fatal("restart disagrees with commit or published an extra change")
	}
}

func TestCheckinDuringExpiryCommit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		j := e.submit(spec("run"))
		ref := e.start("m1", "s1")
		e.clock.Advance(machineLossGrace - time.Second)
		e.checkin("m2", "s2")
		e.clock.Advance(time.Second)
		synctest.Wait()

		// Stop the expiry after SQLite commit and before memory publication.
		resume := make(chan struct{})
		e.q.db.Subscribe(func(store.Commit) { <-resume })
		var tickErr error
		go func() { tickErr = e.q.Tick(e.ctx) }()
		synctest.Wait()
		r := running(ref)
		r.LiveTree = true
		var proof contract.CheckinReply
		var proofErr error
		go func() {
			proof, proofErr = e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Attempts: []contract.AttemptReport{r}})
		}()
		synctest.Wait()
		if proof.Period != 0 {
			t.Error("accepted live proof against pre-expiry state")
		}
		close(resume)
		synctest.Wait()
		if tickErr != nil || proofErr != nil || proof.Period == 0 || len(proof.Stale) != 0 {
			t.Fatalf("expiry: %v, proof: %+v %v", tickErr, proof, proofErr)
		}
		e.tick()
		offer := find(e.checkin("m2", "s2"), contract.ActStart)
		again := e.checkin("m1", "s1", r)
		if offer != nil || len(again.Stale) != 0 {
			t.Fatalf("replacement offered: %v, original stale: %v", offer != nil, again.Stale)
		}
		e.reopen()
		if job := e.job(j.ID); job.Attempt != ref.Attempt || job.State != contract.StateRunning || job.Losses != 0 {
			t.Fatalf("after restart: attempt %d, state %s, losses %d", job.Attempt, job.State, job.Losses)
		}
	})
}

func TestCheckinAcknowledgementsDuringCommit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		s := spec("private")
		s.WorkerData = contract.WorkerDataEphemeral
		e.submit(s)
		deleted := e.start("m1", "s1")
		if err := e.complete("m1", "s1", deleted, true, contract.OutcomeAccepted, nil); err != nil {
			t.Fatal(err)
		}
		j := e.submit(spec("cancel"))
		released := e.start("m1", "s1")
		if _, err := e.q.Cancel(e.ctx, j.ID); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		c := contract.Checkin{Machine: "m1", Session: "s1", Attempts: []contract.AttemptReport{
			{Ref: released, Phase: contract.PhaseReleased, Started: true, StartedAt: &t0},
			{Ref: deleted, Phase: contract.PhaseReleased, PrivateData: true,
				Deletion: &contract.DeletionReceipt{Machine: "m1", Verified: true, At: t0,
					Removed: []string{"attempt_tree", "custody_payload"}}},
		}}
		base := e.q.db.Seq()
		next := make(chan struct{})
		e.q.db.Subscribe(func(store.Commit) { <-next })
		var writeErr, checkErr error
		go func() { writeErr = e.q.SetSetting(e.ctx, "unrelated", []byte("1")) }()
		synctest.Wait()
		var reply contract.CheckinReply
		go func() { reply, checkErr = e.q.Checkin(e.ctx, c) }()
		synctest.Wait()
		if reply.Period != 0 {
			t.Error("acknowledged during unrelated write")
		}
		next <- struct{}{}
		synctest.Wait()
		if reply.Period != 0 {
			t.Error("acknowledged before publishing custody")
		}
		close(next)
		synctest.Wait()
		if writeErr != nil || checkErr != nil || len(reply.Stale) != 0 ||
			!slices.Equal(reply.ReleaseAcks, []contract.AttemptRef{released}) ||
			!slices.Equal(reply.DeletionAcks, []contract.AttemptRef{deleted}) {
			t.Fatalf("write: %v, check-in: %+v %v", writeErr, reply, checkErr)
		}
		// Lose the reply, restart, and present both receipts again.
		e.reopen()
		replay, err := e.q.Checkin(e.ctx, c)
		if err != nil || len(replay.Stale) != 0 || !slices.Equal(replay.ReleaseAcks, reply.ReleaseAcks) ||
			!slices.Equal(replay.DeletionAcks, reply.DeletionAcks) || e.q.db.Seq() != base+2 {
			t.Fatalf("replay: %+v %v, writes: %d", replay, err, e.q.db.Seq()-base)
		}
		// The worker drops both acknowledged receipts. Give the planner
		// one busy round to refill, then resume idle check-ins.
		c.Attempts = nil
		for _, want := range []time.Duration{busyPeriod, idlePeriod} {
			beat, err := e.q.Checkin(e.ctx, c)
			if err != nil || beat.Period != want {
				t.Fatalf("after release: period %v, want %v, err %v", beat.Period, want, err)
			}
		}
	})
}

// Status and logs answer while a commit is on its way to disk, from what is
// already committed. A file check whose sender gave up writes nothing.
func TestReadsDuringCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		j := e.submit(spec("run"))
		synctest.Wait()
		next := make(chan struct{})
		e.q.db.Subscribe(func(store.Commit) { <-next })
		var cancelErr error
		go func() { _, cancelErr = e.q.Cancel(e.ctx, j.ID) }()
		synctest.Wait()
		answered := 0
		go func() {
			got, err := e.q.Job(e.ctx, j.ID)
			if err != nil || got.State != contract.StateQueued {
				t.Errorf("status during a commit: %s %v", got.State, err)
			}
			answered++
			if _, err := e.q.Logs(e.ctx, j.ID, 0); err != nil {
				t.Error(err)
			}
			answered++
		}()
		synctest.Wait()
		if answered != 2 {
			t.Errorf("%d of 2 reads answered during a commit", answered)
		}
		e.blobs.add(ref(1))
		gone, hangUp := context.WithCancel(e.ctx)
		var reuseErr error
		go func() { _, reuseErr = e.q.FileReused(gone, ref(1)) }()
		synctest.Wait()
		hangUp()
		close(next)
		synctest.Wait()
		if !errors.Is(reuseErr, context.Canceled) {
			t.Errorf("a file check whose sender left: %v", reuseErr)
		}
		if got := e.job(j.ID); cancelErr != nil || got.State != contract.StateCancelled {
			t.Fatalf("after the commit: %s %v", got.State, cancelErr)
		}
	})
}

func TestViewIncludesPublishedJobEvent(t *testing.T) {
	for _, name := range []string{"submit", "resume"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newEnv(t)
				change := func() (contract.Job, error) {
					return e.q.Submit(e.ctx, contract.SubmitRequest{Spec: spec("run")})
				}
				if name == "resume" {
					_, err := e.q.db.Write(func(tx *store.Tx) error {
						return tx.PutJob(&store.Job{
							ID: "failed", Spec: spec("run"), State: contract.StateFailed,
							Diagnostic: "infrastructure_retries_exhausted", Queued: t0, FinishedAt: tptr(t0),
							Revision: 1, Checkpoint: &store.Checkpoint{Generation: 1, Files: contract.FileManifest{"save": ref(1)}},
						})
					})
					must(t, err)
					view, err := e.q.View(e.ctx)
					must(t, err)
					if view.Retained != 1 || len(view.Jobs) != 1 || view.Jobs[0].State != contract.StateFailed {
						t.Fatalf("checkpoint job missing before resume: %+v", view.Jobs)
					}
					change = func() (contract.Job, error) {
						return e.q.Resume(e.ctx, "failed", contract.ResumeJobRequest{})
					}
				}
				ctx, cancel := context.WithCancel(e.ctx)
				defer cancel()
				stream, err := e.q.Events(ctx, e.q.EventSequence())
				must(t, err)
				install := make(chan struct{})
				defer func() {
					if install != nil {
						close(install)
					}
				}()
				gate := install
				e.q.db.Subscribe(func(store.Commit) { <-gate })
				var changeErr error
				go func() { _, changeErr = change() }()
				synctest.Wait()
				var event contract.Event
				select {
				case event = <-stream.Events:
				default:
					t.Fatal("job event was not published")
				}
				if event.Kind != "job" || event.State != contract.StateQueued {
					t.Fatalf("expected a queued job event: %+v", event)
				}
				var view contract.View
				var viewErr error
				done := make(chan struct{})
				go func() {
					defer close(done)
					view, viewErr = e.q.View(ctx)
				}()
				synctest.Wait()
				select {
				case <-done:
					t.Errorf("view answered before install: event %d, view %d, jobs %+v", event.Seq, view.Seq, view.Jobs)
				default:
				}
				close(install)
				install = nil
				synctest.Wait()
				<-done
				must(t, changeErr)
				must(t, viewErr)
				if view.Seq < event.Seq || len(view.Jobs) != 1 || view.Jobs[0].ID != event.Job || view.Jobs[0].State != event.State {
					t.Fatalf("view does not include event %+v: cursor %d jobs %+v", event, view.Seq, view.Jobs)
				}
			})
		})
	}
}

func TestViewKeepsJobsAcrossRetentionTransition(t *testing.T) {
	for _, name := range []string{"resume already writing", "resume after live snapshot", "finish after live snapshot"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newEnv(t)
				anchor := e.submit(spec("anchor"))
				id := "failed"
				change := func() error {
					_, err := e.q.Resume(e.ctx, id, contract.ResumeJobRequest{})
					return err
				}
				if name == "finish after live snapshot" {
					id = e.submit(spec("finish")).ID
					change = func() error {
						_, err := e.q.Cancel(e.ctx, id)
						return err
					}
				} else {
					_, err := e.q.db.Write(func(tx *store.Tx) error {
						return tx.PutJob(&store.Job{
							ID: id, Spec: spec("resume"), State: contract.StateFailed,
							Diagnostic: "infrastructure_retries_exhausted", Queued: t0, FinishedAt: tptr(t0),
							Revision: 1, Checkpoint: &store.Checkpoint{Generation: 1, Files: contract.FileManifest{"save": ref(1)}},
						})
					})
					must(t, err)
				}
				before, err := e.q.View(e.ctx)
				must(t, err)
				if len(before.Jobs) != 2 {
					t.Fatalf("expected two jobs before change: %+v", before.Jobs)
				}

				read := make(chan struct{})
				resumeRead := make(chan struct{})
				unblockRead := sync.OnceFunc(func() { close(resumeRead) })
				defer unblockRead()
				snapshotTaken := sync.OnceFunc(func() { close(read) })

				var changeErr error
				commit := make(chan struct{})
				unblockWriter := sync.OnceFunc(func() { close(commit) })
				defer unblockWriter()
				if name == "resume already writing" {
					writing := make(chan struct{})
					go func() {
						e.q.mu.Lock()
						defer e.q.mu.Unlock()
						changeErr = e.q.tx(func(w *txn) error {
							j := w.job(id)
							j.State, j.FinishedAt = contract.StateQueued, nil
							w.extra = append(w.extra, func(*store.Tx) error {
								close(writing)
								<-commit
								return nil
							})
							return nil
						})
					}()
					<-writing
				}
				var view contract.View
				var viewErr error
				go func() {
					view, viewErr = e.q.consistentView(e.ctx, func(now time.Time, seq uint64, unlock func()) (contract.View, error) {
						return e.q.view(now, seq, func() {
							unlock()
							snapshotTaken()
							<-resumeRead
						})
					})
				}()
				synctest.Wait()
				if name == "resume already writing" {
					unblockWriter()
					synctest.Wait()
					must(t, changeErr)
				} else {
					<-read
					must(t, change())
				}
				unblockRead()
				synctest.Wait()
				must(t, viewErr)
				ids := make([]string, 0, len(view.Jobs))
				for _, j := range view.Jobs {
					ids = append(ids, j.ID)
				}
				if !slices.Contains(ids, id) || !slices.Contains(ids, anchor.ID) || len(ids) != 2 {
					t.Fatalf("expected jobs %s and %s once each, got %v", id, anchor.ID, ids)
				}
			})
		})
	}
}

func TestCheckinWriterFairness(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		e.checkin("m1", "s")
		e.checkin("m2", "s")
		synctest.Wait()
		// Keep both workers submitting inventory changes. Release one
		// commit at a time so the other worker is always waiting.
		next := make(chan struct{})
		writes := 0
		e.q.db.Subscribe(func(store.Commit) {
			writes++
			<-next
		})
		report := func(machine string) {
			for i := range 32 {
				inv := inventory
				inv.Fingerprint = fmt.Sprint(i)
				if _, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: machine, Session: "s", Inventory: &inv}); err != nil {
					t.Error(err)
					return
				}
			}
		}
		go report("m1")
		synctest.Wait()
		go report("m2")
		synctest.Wait()
		var prune, sweep int
		batch := func(at *int) {
			_, err := e.q.maintenance().Write(func(*store.Tx) error {
				*at = writes
				return nil
			})
			if err != nil {
				t.Error(err)
			}
		}
		go batch(&prune)
		synctest.Wait()
		go batch(&sweep)
		for range 64 {
			synctest.Wait()
			next <- struct{}{}
		}
		synctest.Wait()
		if prune != 2 || sweep != 3 {
			t.Fatalf("prune and sweep ran after %d and %d writes, want 2 and 3", prune, sweep)
		}
	})
}

func TestWithdrawReplicaBeforeFirstGrant(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newEnv(t)
	var q contract.Queue = e.q
	check := workerReport()
	srv := httptest.NewServer(api.Handler(q, e.blobs, api.Options{Token: "fixture"}))
	defer srv.Close()
	c, err := client.New(client.Config{Queue: srv.URL, Token: "fixture"})
	must(t, err)
	s := spec("run")
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}}}
	ordinary, err := q.Submit(ctx, contract.SubmitRequest{Spec: s})
	must(t, err)
	ordinaryChild := ordinary.FanOut.Children[0]
	_, err = c.CancelInProject(ctx, ordinaryChild, s.Project)
	must(t, err)
	if _, err := c.WithdrawReplica(ctx, ordinaryChild); code(err) != "replica_not_queued" {
		t.Fatalf("withdrawal accepted a cancelled ordinary piece: %v", err)
	}
	s.Class, s.Preemptible, s.SubmissionKey = "interactive", true, "waiting"
	j, err := q.Submit(ctx, contract.SubmitRequest{Spec: s, QueueReplicas: true})
	must(t, err)
	child := j.FanOut.Children[0]
	for _, id := range []string{j.ID, child[:8]} {
		if _, err := c.WithdrawReplica(ctx, id); code(err) != "replica_not_queued" {
			t.Fatalf("withdrew by parent or prefix: %v", err)
		}
	}
	for range 2 {
		ack, err := c.WithdrawReplica(ctx, child)
		must(t, err)
		if !ack.WillNotRun || ack.State != "cancelled" || *ack.JobID != child {
			t.Fatalf("withdrawal acknowledgement %+v", ack)
		}
	}

	check.Sample.At, check.Sample.Sequence = e.clock.Now(), 1
	_, err = q.Checkin(ctx, check)
	must(t, err)
	s.SubmissionKey = "granted"
	s.PlacementCost = &contract.PlacementCost{Version: 1, Rows: []contract.PlacementTime{
		{Machine: "worker", Inventory: "fp", LowUS: 100, HighUS: 200},
	}}
	before := q.EventSequence()
	preview, err := q.PreviewReplicas(ctx, contract.ReplicaPreviewRequest{Sets: []contract.Spec{s, s}})
	must(t, err)
	if len(preview.Sets) != 2 || !reflect.DeepEqual(preview.Sets[0], preview.Sets[1]) ||
		preview.Sequence != before || q.EventSequence() != before {
		t.Fatalf("alternatives changed the queue or competed: %+v, before %d", preview, before)
	}
	first := preview.Sets[0][0]
	if !first.Ready || first.Machine != "worker" || first.WaitUS == nil || *first.WaitUS != 0 ||
		first.Service == nil || first.Service.LowUS != 100 {
		t.Fatalf("preview did not price the available worker: %+v", first)
	}
	j, err = q.Submit(ctx, contract.SubmitRequest{Spec: s, Replicas: true})
	must(t, err)
	child = j.FanOut.Children[0]
	if _, err := c.WithdrawReplica(ctx, child); code(err) != "replica_not_queued" {
		t.Fatalf("withdrew an existing grant: %v", err)
	}
	after, err := q.Job(ctx, child)
	must(t, err)
	if after.State != contract.StateRunning || after.Attempt != 1 {
		t.Fatalf("grant changed: state %s attempt %d", after.State, after.Attempt)
	}

	// The machine keeps the recipe's launch failure after its engine goes.
	round := func(reports ...contract.AttemptReport) contract.CheckinReply {
		t.Helper()
		check.Sample.Sequence++
		check.Attempts = reports
		reply, err := q.Checkin(ctx, check)
		must(t, err)
		return reply
	}
	offer := round()
	if find(offer, contract.ActStart) == nil {
		t.Fatalf("the engine was not offered: %+v", offer)
	}
	round(contract.AttemptReport{Ref: contract.AttemptRef{Job: child, Attempt: 1}, Phase: contract.PhaseRefused,
		Cause: &contract.Cause{Operation: "launch", Class: "host", Code: "launcher_failed", Reason: "no launcher"}})
	_, err = q.Cancel(ctx, child)
	must(t, err)
	round()
	other := s
	other.Run.Command = []string{"another-engine"}
	preview, err = q.PreviewReplicas(ctx, contract.ReplicaPreviewRequest{Sets: []contract.Spec{s, other}, Queued: true})
	must(t, err)
	refused := preview.Sets[0][0]
	if refused.Ready || refused.Reason.Code != contract.ReasonRetrying || !refused.Reason.By.Equal(e.clock.Now().Add(time.Minute)) ||
		!preview.Sets[1][0].Ready || preview.Best == nil || *preview.Best != 1 {
		t.Fatalf("after a refused launch: %+v", preview)
	}
	e.clock.Advance(time.Minute)
	check.Sample.At = e.clock.Now()
	round()
	preview, err = q.PreviewReplicas(ctx, contract.ReplicaPreviewRequest{Sets: []contract.Spec{s, other}, Queued: true})
	must(t, err)
	if !preview.Sets[0][0].Ready {
		t.Fatalf("after the retry delay: %+v", preview)
	}
}

func TestJobPrioritySurvivesRestartAndReplay(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := fanOutSpec()
	s.SubmissionKey = "priority"
	s.Preemptible, s.ReplicaSpare = true, true
	if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s}); code(err) != "job_spec_invalid" {
		t.Fatalf("normal work for idle time only: %v", err)
	}
	s.Preemptible, s.ReplicaSpare = false, false
	s.Class, s.Priority = s.EffectiveClass(), "low"
	if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s}); code(err) != "job_priority_invalid" {
		t.Fatalf("unsafe low: %v", err)
	}
	s.Preemptible, s.ReplicaSpare = true, true
	j := e.submit(s)
	if j.Spec.Class != s.Class || j.Spec.JobPriority != "low" {
		t.Fatalf("scheduling spelling changed class or priority: %+v", j.Spec)
	}
	s.Priority, s.JobPriority = "", "low"
	if got := e.submit(s); got.ID != j.ID {
		t.Fatalf("canonical spelling created a second job: %s != %s", got.ID, j.ID)
	}
	req := contract.PriorityRequest{Project: "other", Priority: "urgent"}
	if _, err := e.q.Reprioritize(e.ctx, j.ID, req); code(err) != "job_project_mismatch" {
		t.Fatalf("wrong owner: %v", err)
	}
	req.Project = s.Project
	if _, err := e.q.Reprioritize(e.ctx, j.ID, req); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	if got := e.submit(s); got.ID != j.ID || got.Spec.JobPriority != "urgent" {
		t.Fatalf("replay: %s %s", got.ID, got.Spec.JobPriority)
	}
	for _, id := range j.FanOut.Children {
		if got := e.job(id); got.Spec.JobPriority != "urgent" {
			t.Fatalf("piece %s: %s", id, got.Spec.JobPriority)
		}
	}
}

// A running job is served by its new priority at the worker's next check-in,
// and again if that worker restarts and falls back to what it was started with.
func TestRunningJobGetsItsNewPriority(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("train")
	s.Preemptible = true
	j := e.submit(s)
	r := e.start("m1", "s1")
	ordered := func(ranked, want string) {
		t.Helper()
		report := running(r)
		report.Priority = ranked
		got := ""
		if d := find(e.checkin("m1", "s1", report), contract.ActRank); d != nil {
			got = d.Priority
		}
		if got != want {
			t.Fatalf("a job ranked as %q was ordered to rank as %q, want %q", ranked, got, want)
		}
	}
	ordered("normal", "")
	if _, err := e.q.Reprioritize(e.ctx, j.ID, contract.PriorityRequest{Project: s.Project, Priority: "low"}); err != nil {
		t.Fatal(err)
	}
	ordered("normal", "low")
	ordered("low", "")
	ordered("", "") // a worker that can't change it
	e.reopen()
	ordered("normal", "low")
}

func TestYieldPausesAfterExactRelease(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	s := spec("train")
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	j := e.submit(s)
	r := e.start("m1", "s1")
	one := 1
	if _, err := e.q.Pause(e.ctx, j.ID, contract.PauseJobRequest{Reason: "owner", Yield: true, Project: "p", IfAttempt: &one}); err != nil {
		t.Fatal(err)
	}
	d := find(e.checkin("m1", "s1", running(r)), contract.ActStop)
	if d == nil || !d.Save {
		t.Fatal("yield did not stop with save")
	}
	notice := "Save 1 was not kept."
	must(t, e.q.AppendLogs(e.ctx, contract.LogBatch{Machine: "m1", Session: "s1",
		Chunks: []contract.LogChunk{{Ref: r, Text: notice}}}))
	must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: r, Machine: "m1", Session: "s1",
		Outcome: contract.OutcomePlanned, Released: true, CheckpointNotices: []string{notice}}))
	e.tick() // publish a plan that includes the pause
	paused := e.job(j.ID)
	if !slices.Equal(paused.CheckpointNotices, []string{notice}) {
		t.Fatalf("paused checkpoint notices = %v", paused.CheckpointNotices)
	}
	if paused.State != contract.StatePaused || paused.Losses != 0 || paused.Hold == nil || paused.Hold.Detail != "owner" {
		t.Fatalf("after yield: %+v", paused)
	}
	resumed, err := e.q.Resume(e.ctx, j.ID, contract.ResumeJobRequest{IfRevision: paused.PauseRevision})
	if err != nil || resumed.State != contract.StateQueued || resumed.Hold != nil || resumed.Reason != "" {
		t.Fatalf("before the next plan: %+v %v", resumed, err)
	}
	next := e.start("m1", "s1")
	got := e.job(j.ID)
	if got.State != contract.StateRunning || next.Attempt != r.Attempt+1 || got.Hold != nil || got.Pause != nil || got.Reason != "" {
		t.Fatalf("after the next grant: %+v", got)
	}
	must(t, e.complete("m1", "s1", next, true, contract.OutcomeAccepted, nil))
	if got := e.job(j.ID); got.State != contract.StateSucceeded || len(got.CheckpointNotices) != 0 {
		t.Fatalf("successful retry has state %s and notices %v", got.State, got.CheckpointNotices)
	}
	rows, err := e.q.Logs(e.ctx, j.ID, 0)
	must(t, err)
	if !slices.ContainsFunc(rows, func(row contract.Log) bool { return row.Attempt == r.Attempt && row.Text == notice }) {
		t.Fatalf("original attempt notice missing from logs: %v", rows)
	}
}

func TestFirstSaveDirectiveKeepsLegacyAllowance(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	s := spec("train")
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	j := e.submit(s)
	ref := e.start("m1", "s1")
	one := 1
	if _, err := e.q.Pause(e.ctx, j.ID, contract.PauseJobRequest{Reason: "owner", Yield: true, Project: "p", IfAttempt: &one}); err != nil {
		t.Fatal(err)
	}

	d := find(e.checkin("m1", "s1", running(ref)), contract.ActStop)
	// The 35a20f3ec worker arms any positive Grace as a hard deadline.
	if d == nil || !d.Save || d.Grace != 15*time.Minute {
		t.Fatalf("legacy stop = %+v, want the original first-save deadline", d)
	}
	kill := e.clock.After(d.Grace)
	window := e.q.window("m1")
	report := running(ref)
	report.Phase, report.Stopping = contract.PhaseSaving, true
	// A legacy worker does not report checkpoint bytes, so the queue sees
	// only the saving phase while it writes.
	for range 4 {
		e.clock.Advance(window)
		d = find(e.checkin("m1", "s1", report), contract.ActStop)
		if d == nil || !d.Save || d.Grace != 15*time.Minute {
			t.Fatalf("legacy stop during the save = %+v", d)
		}
		select {
		case <-kill:
			t.Fatal("legacy worker would kill an active first save")
		default:
		}
	}
}

func TestInfrastructureLossHistoryKeepsJobRunnable(t *testing.T) {
	t.Parallel()
	for _, class := range []string{"production", "experiment"} {
		t.Run(class, func(t *testing.T) {
			e := newEnv(t)
			s := spec("x")
			s.Class = class
			j := e.submit(s)
			for i := 0; i < 3; i++ {
				r := e.start("m1", "s1")
				if err := e.complete("m1", "s1", r, false, contract.OutcomeHostFault, nil); err != nil {
					t.Fatal(err)
				}
			}
			e.reopen()
			r := e.start("m1", "s1")
			if r.Job != j.ID || r.Attempt != 4 {
				t.Fatalf("unexpected replacement: %+v", r)
			}
			if err := e.complete("m1", "s1", r, true, contract.OutcomeAccepted, nil); err != nil {
				t.Fatal(err)
			}
			retries := 0
			if class == "production" {
				retries = 3
			}
			if got := e.job(j.ID); got.State != contract.StateSucceeded || got.Losses != 3 || got.InfrastructureRetries != retries {
				t.Fatalf("unexpected result: %+v", got)
			}
		})
	}
}

func TestScarceYieldSurvivesRestart(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.submit(spec("portable"))
	ref := e.start("m1", "s1")
	e.planner.stop(contract.Stop{Ref: ref, Cause: contract.StopYield, For: "waiter", Grace: time.Minute})
	e.tick()
	if d := find(e.checkin("m1", "s1", running(ref)), contract.ActStop); d == nil || d.Cause != contract.StopYield {
		t.Fatalf("missing yield directive: %+v", d)
	}
	// Hold new grants until we have inspected both snapshots.
	if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true}); err != nil {
		t.Fatal(err)
	}
	e.checkin("m1", "s1", contract.AttemptReport{Ref: ref, Phase: contract.PhaseReleased, Started: true, StartedAt: &t0})
	check := func(want string) {
		t.Helper()
		s := e.snapshot()
		if got := s.Jobs[0].YieldTo; got != want {
			t.Fatalf("yielded to %q, want %q", got, want)
		}
	}
	check("waiter")
	e.reopen()
	check("waiter")
	e.start("m2", "s2")
	check("")
}

func TestGiveUpAtAndStartByFailVisibly(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("x")
	s.Advanced = &contract.Advanced{GiveUpAt: tptr(t0.Add(time.Minute))}
	g := e.submit(s)
	p := spec("y")
	p.Class, p.StartWindow = "production", "150s"
	prod := e.submit(p)
	e.clock.Advance(3 * time.Minute)
	e.tick()
	if got := e.job(g.ID); got.State != contract.StateFailed || got.DiagnosticCode != "give_up_at_reached" {
		t.Fatalf("give_up_at: %s %s", got.State, got.DiagnosticCode)
	}
	if got := e.job(prod.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
		t.Fatalf("start window: %s %s", got.State, got.DiagnosticCode)
	}
	reply, err := e.q.Wait(e.ctx, contract.WaitRequest{IDs: []string{g.ID}})
	if err != nil || len(reply.Jobs) != 1 || !reply.Jobs[0].NoStartRecorded {
		t.Fatalf("expired before start: %+v, %v", reply.Jobs, err)
	}
}

// Production with no start_window or start_by has no deadline: it waits for
// room like any job, and a long window the caller chose is accepted.
func TestProductionStartWindowIsTheCallers(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	p := spec("serve")
	p.Class = "production"
	open := e.submit(p)
	long := spec("long")
	long.Class, long.StartWindow = "production", "3h"
	if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: long}); err != nil {
		t.Fatalf("a 3h start_window was refused: %v", err)
	}
	e.clock.Advance(2 * time.Hour)
	e.tick()
	if got := e.job(open.ID); got.State != contract.StateQueued {
		t.Fatalf("production without a window: %s %s", got.State, got.DiagnosticCode)
	}
}

func TestDependencyReadyOnPieceAcceptance(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	parent := spec("split")
	parent.Outputs = map[string]string{"out.txt": "out.txt"}
	parent.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a", Args: []string{"1"}}, {Key: "b", Args: []string{"2"}}}}
	pj := e.submit(parent)
	if len(pj.FanOut.Children) != 2 {
		t.Fatalf("children %v", pj.FanOut)
	}
	consumer := spec("use")
	consumer.AllowedMachines = []string{"consumer"} // keep it queued while both pieces finish
	consumer.After = &contract.PieceDependency{Job: pj.ID, Piece: "a", Outputs: map[string]string{"in.txt": "out.txt"}}
	cj := e.submit(consumer)
	if got := e.job(cj.ID); got.Dependency == nil || got.Dependency.State != "blocked" || got.Dependency.ReadyAt != nil {
		t.Fatalf("consumer not blocked: %+v", got.Dependency)
	}
	e.blobs.add(ref(7))
	pieceA := pj.FanOut.Children[0]
	e.clock.Advance(time.Second)
	for i := 0; i < 3 && e.job(pj.ID).State != contract.StateSucceeded; i++ {
		r := e.start("m1", "s1")
		code := 0
		must(t, e.q.Complete(e.ctx, contract.AttemptResult{
			Ref: r, Machine: "m1", Session: "s1", Released: true, Success: true, ExitCode: &code,
			Outputs: contract.FileManifest{"out.txt": ref(7)}, OutputsCached: true, Run: time.Minute,
		}))
		if r.Job == pieceA {
			m := e.snapshot().Machines[0]
			key := contract.FileKey(ref(7))
			if !m.RecentInputs[key] || slices.Contains(m.Cached, key) {
				t.Fatal("expected transfer credit without disk credit")
			}
			e.checkin("m1", "s1")
			if e.snapshot().Machines[0].RecentInputs[key] {
				t.Fatal("result hint survived the next cache inventory")
			}
		}
		got := e.job(cj.ID)
		if a := e.job(pieceA); (got.Dependency.State == "ready") != (a.State == contract.StateSucceeded) {
			t.Fatalf("consumer %s while piece a is %s", got.Dependency.State, a.State)
		}
		if got.Dependency.State == "ready" && got.Dependency.Files["in.txt"] != ref(7) {
			t.Fatalf("mapped files %+v", got.Dependency.Files)
		}
	}
	e.clock.Advance(time.Second)
	e.reopen()
	accepted := e.job(pieceA).FinishedAt
	if ready := e.job(cj.ID).Dependency.ReadyAt; ready == nil || accepted == nil || !ready.Equal(*accepted) {
		t.Fatalf("dependency ready at %v, piece accepted at %v", ready, accepted)
	}
	if got := e.job(pj.ID); got.State != contract.StateSucceeded || len(got.OutputRefs) != 2 || got.OutputRefs["a/out.txt"] != ref(7) {
		t.Fatalf("parent %s outputs %v", got.State, got.OutputRefs)
	}
	// After the producer's own retention expires the dependent still needs the bytes.
	e.clock.Advance(DefaultFileRetention + time.Second)
	gone, err := e.q.CondemnFiles(e.ctx, e.clock.Now())
	must(t, err)
	if slices.Contains(gone, ref(7)) {
		t.Fatal("swept a dependent's input")
	}
}

func TestDirectoryOutputKeepsProducerResult(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	producer := spec("report")
	producer.Outputs = map[string]string{"report": "results"}
	producer.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	e.blobs.add(ref(1))
	p := e.submit(producer)
	complete := func(attempt contract.AttemptRef) {
		t.Helper()
		must(t, e.complete("m1", "s1", attempt, true, contract.OutcomeAccepted, contract.FileManifest{"report/summary": ref(1)}))
	}
	first := e.start("m1", "s1")
	complete(first)
	pieces := []string{"a", "b"}
	if first.Job == p.FanOut.Children[1] {
		pieces = []string{"b", "a"}
	}

	pieceUse := spec("use-piece")
	pieceUse.After = &contract.PieceDependency{Job: p.ID, Piece: pieces[0], Outputs: map[string]string{"input": "report"}}
	checkFailedBinding := func(id string) {
		t.Helper()
		got := e.job(id)
		if got.State != contract.StateFailed || got.DiagnosticCode != "upstream_failed" || got.Starts != 0 ||
			!strings.Contains(got.Reason, "producer has no accepted file") {
			t.Fatalf("file binding to a directory: %+v", got)
		}
	}
	checkFailedBinding(e.submit(pieceUse).ID)

	gather := spec("gather")
	gather.After = &contract.PieceDependency{Job: p.ID, Outputs: map[string]string{"first": "a/report", "second": "b/report"}}
	waiting := e.submit(gather)
	complete(e.start("m1", "s1"))
	checkFailedBinding(waiting.ID)

	got := e.job(p.ID)
	if got.State != contract.StateSucceeded || len(got.OutputRefs) != 2 ||
		got.OutputRefs["a/report/summary"] != ref(1) || got.OutputRefs["b/report/summary"] != ref(1) {
		t.Fatalf("producer folders were not kept: %+v", got)
	}
}

func TestDirectoryOutputDoesNotMatchFileReference(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	producer := spec("report")
	producer.Outputs = map[string]string{"report": "results"}
	producer.Reference = contract.FileManifest{"report": ref(2)}
	e.blobs.add(ref(1), ref(2))
	p := e.submit(producer)
	attempt := e.start("m1", "s1")
	must(t, e.complete("m1", "s1", attempt, true, contract.OutcomeAccepted, contract.FileManifest{"report/summary": ref(1)}))
	got := e.job(p.ID)
	if got.State != contract.StateFailed || got.DiagnosticCode != "reference_mismatch" ||
		!strings.Contains(got.Reason, `project reference requires a file at "report"`) || len(got.OutputRefs) != 0 {
		t.Fatalf("file reference to a directory: %+v", got)
	}
}

func TestGatherPricesOnlyMappedPiecesOnTheirWorkers(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("split")
	s.Outputs = map[string]string{"out.txt": "out.txt"}
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}, {Key: "other"}}}
	parent := e.submit(s)
	gather := spec("gather")
	gather.After = &contract.PieceDependency{Job: parent.ID, Outputs: map[string]string{"first": "a/out.txt", "second": "b/out.txt"}}
	child := e.submit(gather)
	workers := []string{"m1", "m2", "m3"}
	for _, id := range workers {
		e.checkin(id, id)
	}
	e.tick()
	expected := map[string]map[string]bool{}
	for _, id := range workers {
		d := find(e.checkin(id, id), contract.ActStart)
		if d == nil {
			t.Fatalf("no piece on %s", id)
		}
		index := slices.Index(parent.FanOut.Children, d.Ref.Job)
		if d.Launch.CacheOutputs != (index < 2) {
			t.Errorf("piece %d cache request = %t", index, d.Launch.CacheOutputs)
		}
		output := ref(index + 1)
		if index < 2 {
			expected[id] = map[string]bool{contract.FileKey(output): true}
		}
		e.blobs.add(output)
		code := 0
		must(t, e.q.Complete(e.ctx, contract.AttemptResult{
			Ref: d.Ref, Machine: id, Session: id, Released: true, Success: true, ExitCode: &code,
			Outputs: contract.FileManifest{"out.txt": output}, OutputsCached: d.Launch.CacheOutputs,
		}))
	}
	if got := e.job(child.ID); got.Dependency.State != "ready" {
		t.Fatalf("gather dependency: %+v", got.Dependency)
	}
	for _, m := range e.snapshot().Machines {
		if !maps.Equal(m.RecentInputs, expected[m.ID]) {
			t.Errorf("worker %s has hints %v, expected %v", m.ID, m.RecentInputs, expected[m.ID])
		}
	}
}

// A finished fan-out's cancellation status says whether its machines were
// released from the parent's own row: it reads no piece rows under the
// queue lock, however many pieces it had. The piece rows are deleted here
// to prove nothing reads them.
func TestFinishedFanOutCancellationReadsNoPieceRows(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	fan := func() contract.Job {
		s := spec("split")
		s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a", Args: []string{"1"}}, {Key: "b", Args: []string{"2"}}}}
		return e.submit(s)
	}
	forget := func(ids ...string) {
		if _, err := e.q.db.Write(func(tx *store.Tx) error {
			for _, id := range ids {
				if err := tx.Delete(store.Jobs, id); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	release := func(id string) string {
		t.Helper()
		j := e.job(id)
		if j.State != contract.StateCancelled || j.Cancellation == nil || j.Cancellation.Release == nil {
			t.Fatalf("%s: %+v", id, j)
		}
		return *j.Cancellation.Release
	}

	ran := fan()
	r := e.start("m1", "s1")
	// No further piece starts: a plan pass after this release would
	// otherwise grant the other piece (or the next fan-out's) to the idle
	// machine, and a cancelled fan-out with a granted attempt rightly waits
	// for its release.
	if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true}); err != nil {
		t.Fatal(err)
	}
	if err := e.complete("m1", "s1", r, true, "", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.q.Cancel(e.ctx, ran.ID); err != nil {
		t.Fatal(err)
	}
	forget(e.job(ran.ID).FanOut.Children...)
	if got := release(ran.ID); got != "confirmed" {
		t.Fatalf("a fan-out whose piece ran: release %s", got)
	}

	never := fan()
	if _, err := e.q.Cancel(e.ctx, never.ID); err != nil {
		t.Fatal(err)
	}
	if got := release(never.ID); got != "not_applicable" {
		t.Fatalf("a fan-out cancelled before any piece started: release %s", got)
	}
	e.reopen()
	if got := release(ran.ID); got != "confirmed" {
		t.Fatalf("after reopening: release %s", got)
	}
}

func TestUpstreamFailureAndCancellationReachConsumers(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	prod := spec("p")
	prod.Outputs = map[string]string{"o": "o"}
	pj := e.submit(prod)
	c := spec("c")
	c.After = &contract.PieceDependency{Job: pj.ID, Outputs: map[string]string{"i": "o"}}
	cj := e.submit(c)
	r := e.start("m1", "s1")
	e.complete("m1", "s1", r, false, contract.OutcomeJobFault, nil)
	if got := e.job(cj.ID); got.State != contract.StateFailed || got.DiagnosticCode != "upstream_failed" {
		t.Fatalf("%s %s", got.State, got.DiagnosticCode)
	}
	p2 := e.submit(prod)
	c2 := spec("c")
	c2.After = &contract.PieceDependency{Job: p2.ID, Outputs: map[string]string{"i": "o"}}
	cj2 := e.submit(c2)
	e.q.Cancel(e.ctx, p2.ID)
	if got := e.job(cj2.ID); got.State != contract.StateCancelled {
		t.Fatalf("consumer of cancelled producer: %s", got.State)
	}
	for _, id := range []string{cj.ID, cj2.ID} {
		if got := e.job(id); got.Attempt != 0 || !strings.Contains(got.Next, "accepted outputs") {
			t.Errorf("%s before launch: attempt %d, next %q", got.DiagnosticCode, got.Attempt, got.Next)
		}
	}

	// A production stage submitted after its producer failed or was
	// cancelled settles in the same write, as r6.77's did, and stays settled
	// across a restart: its start window never begins while it waits. So does
	// a fan-out with a whole-job edge: its edge, not its pieces, decides it
	// (round-7 non-blocking 3).
	late := spec("c")
	late.Class = "production"
	late.After = &contract.PieceDependency{Job: pj.ID, Outputs: map[string]string{"i": "o"}}
	lj := e.submit(late)
	late.After = &contract.PieceDependency{Job: p2.ID, Outputs: map[string]string{"i": "o"}}
	lj2 := e.submit(late)
	late.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a", Args: []string{"1"}}, {Key: "b", Args: []string{"2"}}}}
	fanCancelled := e.submit(late)
	late.After = &contract.PieceDependency{Job: pj.ID, Outputs: map[string]string{"i": "o"}}
	fanFailed := e.submit(late)
	for range 2 {
		if got := e.job(lj.ID); got.State != contract.StateFailed || got.DiagnosticCode != "upstream_failed" {
			t.Fatalf("stage submitted after its producer failed: %s %s", got.State, got.DiagnosticCode)
		}
		if got := e.job(lj2.ID); got.State != contract.StateCancelled || got.DiagnosticCode != "upstream_cancelled" {
			t.Fatalf("stage submitted after its producer was cancelled: %s %s", got.State, got.DiagnosticCode)
		}
		if got := e.job(fanCancelled.ID); got.State != contract.StateCancelled || got.DiagnosticCode != "upstream_cancelled" {
			t.Fatalf("fan-out submitted after its producer was cancelled: %s %s %q", got.State, got.DiagnosticCode, got.Reason)
		}
		if got := e.job(fanFailed.ID); got.State != contract.StateFailed || got.DiagnosticCode != "upstream_failed" {
			t.Fatalf("fan-out submitted after its producer failed: %s %s %q", got.State, got.DiagnosticCode, got.Reason)
		}
		e.reopen()
	}
}

// A stage that an earlier build or the import left waiting on a producer
// that had already failed settles when the queue opens.
func TestOpenSettlesStageWhoseProducerFinished(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	prod := spec("p")
	prod.Outputs = map[string]string{"o": "o"}
	pj := e.submit(prod)
	c := spec("c")
	c.Class = "production"
	c.After = &contract.PieceDependency{Job: pj.ID, Outputs: map[string]string{"i": "o"}}
	cj := e.submit(c)
	e.q.Close()
	db, err := store.Open(e.cfg.DB, e.clock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Write(func(tx *store.Tx) error {
		p, err := tx.Job(pj.ID)
		if err != nil {
			return err
		}
		p.State, p.FinishedAt = contract.StateFailed, tptr(t0)
		return tx.PutJob(p)
	}); err != nil {
		t.Fatal(err)
	}
	db.Close()
	e.open()
	if got := e.job(cj.ID); got.State != contract.StateFailed || got.DiagnosticCode != "upstream_failed" {
		t.Fatalf("stranded stage after reopening: %s %s", got.State, got.DiagnosticCode)
	}
}

// pieceStage submits a two-piece fan-out, starts one piece and submits a
// stage on the other piece. It returns the fan-out, the running piece's
// attempt and the stage.
func pieceStage(e *env) (contract.Job, contract.AttemptRef, contract.Job) {
	e.t.Helper()
	parent := spec("split")
	parent.Outputs = map[string]string{"out.txt": "out.txt"}
	parent.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a", Args: []string{"1"}}, {Key: "b", Args: []string{"2"}}}}
	pj := e.submit(parent)
	first := e.start("m1", "s1")
	other := "a"
	if e.job(first.Job).Batch.Pieces[0].Key == "a" {
		other = "b"
	}
	stage := spec("use")
	stage.Class = "production"
	stage.After = &contract.PieceDependency{Job: pj.ID, Piece: other, Outputs: map[string]string{"in.txt": "out.txt"}}
	return pj, first, e.submit(stage)
}

// A stage on one piece follows that piece alone: when another piece fails
// first and the selected piece then succeeds, the parent fails and the
// stage still becomes ready on the selected piece's outputs.
func TestPieceStageReadyWhenParentFailsOnAnotherPiece(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.blobs.add(ref(7))
	pj, first, sj := pieceStage(e)
	if err := e.complete("m1", "s1", first, false, contract.OutcomeJobFault, nil); err != nil {
		t.Fatal(err)
	}
	second := e.start("m1", "s1")
	if err := e.complete("m1", "s1", second, true, "", contract.FileManifest{"out.txt": ref(7)}); err != nil {
		t.Fatal(err)
	}
	if got := e.job(pj.ID); got.State != contract.StateFailed {
		t.Fatalf("parent %s", got.State)
	}
	got := e.job(sj.ID)
	if got.State.Terminal() || got.Dependency == nil || got.Dependency.State != "ready" || got.Dependency.Files["in.txt"] != ref(7) ||
		got.Dependency.Execution != second {
		t.Fatalf("stage on the succeeded piece: %s %s %+v", got.State, got.DiagnosticCode, got.Dependency)
	}

	// Submitted after the parent finished, a stage on each piece resolves
	// from that piece's stored result.
	firstKey := e.job(first.Job).Batch.Pieces[0].Key
	for key, want := range map[string]string{firstKey: "upstream_failed", e.job(second.Job).Batch.Pieces[0].Key: ""} {
		s := spec("use")
		s.Class = "production"
		s.After = &contract.PieceDependency{Job: pj.ID, Piece: key, Outputs: map[string]string{"in.txt": "out.txt"}}
		got := e.job(e.submit(s).ID)
		switch {
		case want != "" && (got.State != contract.StateFailed || got.DiagnosticCode != want):
			t.Fatalf("late stage on failed piece %s: %s %s", key, got.State, got.DiagnosticCode)
		case want == "" && (got.Dependency == nil || got.Dependency.State != "ready" || got.Dependency.Files["in.txt"] != ref(7)):
			t.Fatalf("late stage on succeeded piece %s: %s %+v", key, got.State, got.Dependency)
		}
	}
}

// Binding a stage to its piece reads the fan-out's tally, never the
// finished siblings' rows: a sibling that finished earlier is neither
// loaded nor rewritten.
func TestPieceStageBindsWithoutTouchingFinishedSiblings(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.blobs.add(ref(7))
	_, first, sj := pieceStage(e)
	if err := e.complete("m1", "s1", first, true, "", contract.FileManifest{"out.txt": ref(7)}); err != nil {
		t.Fatal(err)
	}
	before := e.stored(first.Job).Revision
	second := e.start("m1", "s1")
	if err := e.complete("m1", "s1", second, true, "", contract.FileManifest{"out.txt": ref(7)}); err != nil {
		t.Fatal(err)
	}
	if got := e.job(sj.ID); got.Dependency == nil || got.Dependency.State != "ready" {
		t.Fatalf("stage %s %+v", got.State, got.Dependency)
	}
	if after := e.stored(first.Job).Revision; after != before {
		t.Fatalf("finished sibling rewritten: revision %d -> %d", before, after)
	}
}

func TestLogsNoneAcknowledgesOldWorkerAndHidesExistingRows(t *testing.T) {
	e := newEnv(t)
	s := spec("run")
	s.Logs = "none"
	j := e.submit(s)
	r := e.start("m1", "s1")
	const marker = "PRIVATE_OUTPUT_MARKER"
	const old = "PRIVATE_LEGACY_OUTPUT_MARKER"
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		_, err := tx.Append(store.Logs, store.LogRow{Job: j.ID, Attempt: r.Attempt, Text: old, End: int64(len(old))}, j.ID, t0.UnixNano())
		return err
	})
	must(t, err)
	send := func() {
		t.Helper()
		batch := contract.LogBatch{Machine: "m1", Session: "s1", Chunks: []contract.LogChunk{
			{Ref: r, Text: marker},
			{Ref: r, Span: &contract.LogSpan{Stream: "combined", Offset: int64(len(old)), Count: int64(len(marker)), Data: []byte(marker)}},
		}}
		must(t, e.q.AppendLogs(e.ctx, batch))
	}
	send()
	must(t, e.complete("m1", "s1", r, false, contract.OutcomeJobFault, nil))
	rows := 0
	must(t, e.q.read(func(tx *store.Tx) error {
		return tx.Scan(store.Logs, "job=?", []any{j.ID}, func(_ string, _ []byte) error {
			rows++
			return nil
		})
	}))
	if rows != 1 {
		t.Fatalf("stored %d rows, expected only the legacy row", rows)
	}
	e.reopen()
	req := httptest.NewRequest(http.MethodGet, "/api/jobs/"+j.ID+"/logs", nil)
	req.Header.Set("Authorization", "Bearer fixture")
	reply := httptest.NewRecorder()
	api.Handler(e.q, e.blobs, api.Options{Token: "fixture"}).ServeHTTP(reply, req)
	if reply.Code != http.StatusOK || strings.TrimSpace(reply.Body.String()) != "[]" {
		t.Fatalf("logs: %d %q", reply.Code, reply.Body.String())
	}
}

// A chunk continues the log exactly where it ends, whatever the worker lost,
// and an ended cluster's worker learns which of its sessions the queue holds.
func TestLogSpansAndQueueMove(t *testing.T) {
	e := newEnv(t)
	e.submit(spec("run"))
	r := e.start("m1", "s1")
	send := func(offset int64, data string) error {
		return e.q.AppendLogs(e.ctx, contract.LogBatch{Machine: "m1", Session: "s1", Chunks: []contract.LogChunk{{Ref: r,
			Span: &contract.LogSpan{Stream: "combined", Offset: offset, Count: int64(len(data)), Data: []byte(data)}}}})
	}
	must(t, send(0, "caf\xc3"))
	for _, offset := range []int64{0, 9} { // a lost reply, and a gap
		var refusal *contract.APIError
		if err := send(offset, "caf\xc3"); !errors.As(err, &refusal) || refusal.Code != contract.LogCursorConflict || refusal.LogOffset == nil || *refusal.LogOffset != 4 {
			t.Fatalf("offset %d: %v", offset, err)
		}
	}
	e.move(nil)
	e.reopen()
	must(t, send(4, "\xa9\n"))
	logs, err := e.q.Logs(e.ctx, r.Job, 0)
	if err != nil || len(logs) != 2 || logs[0].Text+logs[1].Text != "café\n" {
		t.Fatalf("logs %+v %v", logs, err)
	}
	for machine, session := range map[string]string{"m1": "s1", "unknown": ""} {
		reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: machine, Session: "s2", PreviousSession: "s1", Round: 3})
		if err != nil || reply.Moved == nil || reply.Moved.Cluster != "old" || reply.Moved.Session != session {
			t.Fatalf("%s: %+v %v", machine, reply.Moved, err)
		}
	}
	must(t, send(6, "still s1\n"))
}

// move stores a signed move to this queue, after edit has changed it.
func (e *env) move(edit func(*contract.QueueMoveRecord)) {
	e.t.Helper()
	key, signer, err := ed25519.GenerateKey(rand.Reader)
	must(e.t, err)
	m := contract.QueueMoveRecord{QueueMove: contract.QueueMove{Cluster: "old", Term: 7, Queue: contract.QueueID(e.q.ID())}, SealKey: key}
	m.Signature = ed25519.Sign(signer, m.SigningBytes())
	if edit != nil {
		edit(&m)
	}
	raw, err := json.Marshal(m)
	must(e.t, err)
	must(e.t, e.q.SetSetting(e.ctx, contract.SettingQueueMove, raw))
}

func numbered(machine string, round uint64) contract.Checkin {
	inv := inventory
	return contract.Checkin{Machine: machine, Session: "s1", Round: round, Inventory: &inv,
		Sample: contract.Sample{At: t0, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}, FreeCPUs: 8}}
}

// logWithoutEnd stores a log row that doesn't say where the stream stands.
func (e *env) logWithoutEnd(r contract.AttemptRef) {
	e.t.Helper()
	must(e.t, e.q.AppendLogs(e.ctx, contract.LogBatch{Machine: "m1", Session: "s1", Chunks: []contract.LogChunk{{Ref: r, Text: "AAAA"}}}))
}

// expire leaves the attempt's machine offline until the attempt expires.
func (e *env) expire(r contract.AttemptRef) {
	e.t.Helper()
	for range 60 {
		e.clock.Advance(10 * time.Second)
		e.tick()
		e.q.mu.Lock()
		a := e.q.attempts[store.AttemptID(r)]
		expired := a.ExpiredAt != nil && a.EndedAt == nil
		e.q.mu.Unlock()
		if expired {
			return
		}
	}
	e.t.Fatal("the attempt never expired")
}

func TestQueueMoveRefusesIncompleteImport(t *testing.T) {
	for name, damage := range map[string]func(*env, contract.AttemptRef){
		"empty move": func(e *env, _ contract.AttemptRef) {
			e.move(func(m *contract.QueueMoveRecord) { *m = contract.QueueMoveRecord{} })
		},
		"unsigned move": func(e *env, _ contract.AttemptRef) { e.move(func(m *contract.QueueMoveRecord) { m.Signature = nil }) },
		"signed for another queue": func(e *env, _ contract.AttemptRef) {
			other := newEnv(e.t)
			other.move(func(m *contract.QueueMoveRecord) {
				raw, err := json.Marshal(m)
				must(e.t, err)
				must(e.t, e.q.SetSetting(e.ctx, contract.SettingQueueMove, raw))
			})
		},
		"log without its end": (*env).logWithoutEnd,
		"expired attempt's log without its end": func(e *env, r contract.AttemptRef) {
			e.logWithoutEnd(r)
			e.expire(r) // its worker can return and recover it
		},
		"live attempt without its machine": func(e *env, _ contract.AttemptRef) {
			_, err := e.q.db.Write(func(tx *store.Tx) error { return tx.Delete(store.Machines, "m1") })
			must(e.t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.submit(spec("run"))
			r := e.start("m1", "s1")
			e.move(nil)
			damage(e, r)
			must(t, e.q.Close())
			for range 2 { // a refusal doesn't count as a check
				if q, err := Open(e.cfg); err == nil {
					q.Close()
					t.Fatal("opened")
				} else {
					t.Log(err)
				}
			}
		})
	}
}

// Once a complete import has opened, the check of its records is over: the
// queue restarts whatever its own rows look like by then.
func TestServedQueueRestartsAfterMove(t *testing.T) {
	e := newEnv(t)
	e.submit(spec("run"))
	r := e.start("m1", "s1")
	must(t, e.q.AppendLogs(e.ctx, contract.LogBatch{Machine: "m1", Session: "s1", Chunks: []contract.LogChunk{{Ref: r,
		Span: &contract.LogSpan{Stream: "combined", Count: 4, Data: []byte("AAAA")}}}}))
	e.expire(r)
	e.move(nil)
	e.reopen()
	custodyCheckin(e, "m1", "s1", "", contract.AttemptReport{Ref: r, Phase: contract.PhaseRunning, LiveTree: true, StartedAt: &t0})
	if j := e.job(r.Job); j.State != contract.StateRunning || j.Attempt != r.Attempt {
		t.Fatalf("the attempt did not recover: %s, attempt %d", j.State, j.Attempt)
	}
	e.reopen()
	e.logWithoutEnd(r)
	e.reopen()
}

// A machine still in numbered rounds keeps its running job, takes no new
// one, and is named.
func TestMachineThatCannotMove(t *testing.T) {
	e := newEnv(t)
	e.submit(spec("run"))
	live := e.start("m1", "s1")
	e.checkin("m2", "s1")
	waiting := e.submit(spec("wait"))
	e.tick()
	id := store.AttemptID(contract.AttemptRef{Job: waiting.ID, Attempt: 1})
	if a := e.q.attempts[id]; a == nil || !a.Unsent {
		t.Fatalf("no unsent grant to test: %+v", a)
	}
	e.move(nil)
	e.reopen()

	// A write in progress must not let the round pass as an ordinary check-in.
	writing, release := make(chan struct{}), make(chan struct{})
	defer func() {
		if release != nil {
			close(release)
		}
	}()
	go func(release <-chan struct{}) {
		e.q.mu.Lock()
		e.q.mu.outside(func() { close(writing); <-release })
		e.q.mu.Unlock()
	}(release)
	<-writing
	replies := make(chan contract.CheckinReply, 1)
	go func() {
		reply, err := e.q.Checkin(e.ctx, numbered("m2", 1))
		if err != nil {
			t.Error(err)
		}
		replies <- reply
	}()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for {
		e.q.mu.state.Lock()
		waiting := len(e.q.mu.ordinary) == 1
		e.q.mu.state.Unlock()
		if waiting {
			break
		}
		select {
		case reply := <-replies:
			t.Fatalf("answered before the previous write finished: %+v", reply)
		case <-deadline.C:
			t.Fatal("the moved check-in did not wait for the previous write")
		case <-poll.C:
		}
	}
	close(release)
	release = nil
	if reply := <-replies; reply.Moved == nil || !e.q.machines["m2"].lastSeen.IsZero() {
		t.Fatalf("answered as an ordinary check-in: %+v", reply)
	}
	if a := e.q.attempts[id]; a != nil {
		t.Fatalf("a machine that cannot start it still holds the job: %+v", a)
	}
	for n := range uint64(130) { // over two hours
		e.clock.Advance(time.Minute)
		for _, m := range []string{"m1", "m2"} {
			if _, err := e.q.Checkin(e.ctx, numbered(m, n+2)); err != nil {
				t.Fatal(err)
			}
		}
		e.tick()
	}
	if a := e.q.attempts[store.AttemptID(live)]; a == nil || !a.Executable() {
		t.Fatalf("the running job was given up: %+v", a)
	}
	named := func() (out []string) {
		v, err := e.q.View(e.ctx)
		must(t, err)
		for _, a := range v.Alerts {
			if a.Code == contract.AlertQueueMovePending {
				out = append(out, a.Machine)
			}
		}
		return out
	}
	if got := named(); !slices.Equal(got, []string{"m1", "m2"}) {
		t.Fatalf("named %v", got)
	}
	e.checkin("m1", "s1", running(live))
	if got := named(); !slices.Equal(got, []string{"m2"}) {
		t.Fatalf("named %v after m1 moved", got)
	}
}

func TestRAMProbeDeliveryKeepsServiceGrant(t *testing.T) {
	const gib = 1 << 30
	now := newEnv(t).clock.Now()
	service := contract.AttemptRef{Job: "service", Attempt: 1}
	m := contract.MachineView{ID: "worker", Fresh: true, Lending: true, SetupPermits: 3, Inventory: inventory,
		Sample: contract.Sample{At: now, Relieves: true, FreeCPUs: 8,
			Pools:    []contract.Pool{{Name: "ram", CapacityBytes: 32 * gib, FreeBytes: 31 * gib}},
			Attempts: []contract.AttemptReading{{Ref: service, Footprint: map[string]uint64{"ram": gib}}}},
		Running: []contract.RunningAttempt{{Ref: service, Class: "interactive", Guessed: true,
			Expected: map[string]uint64{"ram": 28 * gib}, Known: map[string]uint64{"ram": gib}}},
	}
	a := &store.Attempt{Ref: contract.AttemptRef{Job: "probe", Attempt: 1}, Machine: m.ID, Cores: 1,
		Expected: map[string]uint64{"ram": 5 * gib}, MemorySources: map[string]contract.MemorySource{"ram": contract.MemoryRAMProbe}}
	j := contract.JobView{ID: a.Ref.Job, Class: "test", Ready: true, Variants: []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}}}}
	check := func() string {
		d := pour.New().(contract.Deliverer).Delivery(now, contract.Policy{}, m, []contract.JobView{j})
		why, _ := d.Check(deliveryStart(a))
		return why
	}
	if why := check(); !strings.Contains(why, "needs 5.0 GiB of RAM") {
		t.Errorf("the service's unused grant should keep the probe out, got %q", why)
	}
	m.Running[0].Expected["ram"] -= gib
	if why := check(); why != "" {
		t.Errorf("the probe fits beside the whole service grant: %s", why)
	}
}

func TestSetupPermitsRecheckedAtDelivery(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = sizedVariants
	e.reopen()
	inv := inventory
	c := contract.Checkin{Machine: "worker", Session: "session", Inventory: &inv, SetupPermits: 3,
		Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}}}
	check := func() []contract.AttemptRef {
		t.Helper()
		reply, err := e.q.Checkin(e.ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		var starts []contract.AttemptRef
		for _, d := range reply.Directives {
			if d.Action == contract.ActStart {
				starts = append(starts, d.Ref)
			}
		}
		return starts
	}
	check()
	for _, cmd := range []string{"one", "two", "three", "four"} {
		e.submit(spec(cmd))
	}
	e.tick()
	// A tighter limit appeared after placement, and a build that takes none of it.
	c.SetupPermits = 1
	c.Environments = map[string]contract.EnvironmentPreparation{"building": {State: contract.EnvironmentBuilding}}
	first := check()
	if len(first) != 1 {
		t.Fatalf("grants beside prewarm: %v", first)
	}
	if retry := check(); !slices.Equal(first, retry) {
		t.Fatalf("lost reply changed offers: %v", retry)
	}
	c.Attempts = []contract.AttemptReport{{Ref: first[0], Phase: contract.PhasePreparing}}
	if got := check(); len(got) != 0 {
		t.Fatalf("overcommitted during install: %v", got)
	}
	now := e.clock.Now()
	c.Attempts[0] = contract.AttemptReport{Ref: first[0], Phase: contract.PhaseRunning, Started: true, StartedAt: &now}
	check() // publish the freed permit before replanning withdrawn grants
	e.tick()
	if got := check(); len(got) != 1 {
		t.Fatalf("after launch: %v", got)
	}
}

func TestLostReplyResendsStartAndRefusedChargesNothing(t *testing.T) {
	t.Run("timed hold during replay", func(t *testing.T) {
		r := liveRig(t)
		w := r.station("worker")
		w.report(t)
		job := r.queue(t, spec("lost"))
		r.plan(t)
		first := w.start(t)
		_, err := r.SetHostOff(t.Context(), timedHold(r))
		must(t, err)
		w.LedgerComplete = false
		w.idle(t)
		if !custodyHeld(r.env, first) {
			t.Fatal("incomplete ledger released an offered start")
		}
		w.LedgerComplete = true
		w.idle(t)
		if custodyHeld(r.env, first) {
			t.Fatal("complete ledger did not release the lost offer")
		}
		r.plan(t)
		if got := r.read(t, job.ID); got.Losses != 0 || got.InfrastructureRetries != 0 || got.Hold == nil || got.Hold.Code != contract.ReasonMachineOff {
			t.Fatalf("withdrawal charged or wrong wait: %+v", got.Hold)
		}
	})
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("x"))
	e.checkin("m1", "s1")
	e.tick()
	first := find(e.checkin("m1", "s1"), contract.ActStart)
	again := find(e.checkin("m1", "s1"), contract.ActStart) // the first reply was lost
	if first == nil || again == nil || first.Ref != again.Ref {
		t.Fatal("start not re-sent with the same ref")
	}
	reply := e.checkin("m1", "s1", contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: &contract.Cause{Operation: "stage", Class: "input"}})
	if find(reply, contract.ActRelease) == nil {
		t.Fatal("refused attempt not released")
	}
	// Requeued with nothing charged; the coalesced plan pass may already
	// have granted it again, which is the no-timer rule, not a failure.
	got := e.job(j.ID)
	if got.State.Terminal() || got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatalf("%s losses=%d retries=%d", got.State, got.Losses, got.InfrastructureRetries)
	}
	if o := e.lastObs(); o.Outcome != contract.OutcomeHostFault {
		t.Fatal("refusal not learned as a host fault")
	}
}

// Capture paired queue snapshots before the grant, then replay the same
// reports through placement and the check-in that delivers it.
func TestRecordedDelivery(t *testing.T) {
	t.Parallel()
	e := darwinEnv(t)
	inv := inventory
	inv.Kind.OS, inv.Kind.Arch = "darwin", "arm64"
	inv.DarwinJobSlots = 2
	e.submit(spec("first"))
	e.submit(spec("second"))
	var reports []contract.Checkin
	for _, free := range []uint64{0, 1, 2} {
		reports = append(reports, contract.Checkin{Machine: "mac", Session: "s", Inventory: &inv, Sample: contract.Sample{
			At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: free << 30}},
		}})
	}
	check := func(c contract.Checkin) []string {
		t.Helper()
		r, err := e.q.Checkin(e.ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, d := range r.Directives {
			if d.Action == contract.ActStart {
				ids = append(ids, d.Ref.Job)
			}
		}
		return ids
	}
	var recorded []contract.Snapshot
	func() {
		// Keep the background pass from committing a grant between recordings.
		e.q.planMu.Lock()
		defer e.q.planMu.Unlock()
		for _, c := range reports {
			check(c)
			recorded = append(recorded, e.snapshot())
		}
	}()
	e.tick()
	quarantine := reports[2]
	quarantine.Sample.DarwinJobsUnavailable = []contract.AttemptRef{{}, {}}
	if got := check(quarantine); len(got) != 0 {
		t.Fatalf("offered withheld account: %v", got)
	}
	for i, s := range recorded {
		// Each shortage retires undelivered grants. Restore room and replan.
		check(reports[2])
		e.tick()
		var want []string
		for _, st := range pour.New().Plan(s).Starts {
			want = append(want, st.Job)
		}
		if got := check(reports[i]); len(want) != i || !slices.Equal(got, want) {
			t.Fatalf("snapshot %d: placement %v, delivery %v", i, want, got)
		}
	}
}

// Replay control changes and check-in orders between a plan and delivery.
// Legacy policy keys also parse when the queue reloads the saved document.
func TestGrantTransitions(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"none", "off-first", "off-second", "cpu-first", "ram-first", "ineligible-first"} {
		for _, first := range []int{0, 1} {
			for _, restart := range []bool{false, true} {
				name := fmt.Sprintf("%s/first=%d/restart=%t", change, first, restart)
				t.Run(name, func(t *testing.T) { checkGrantTransition(t, change, first, restart) })
			}
		}
	}
}

func checkGrantTransition(t *testing.T, change string, first int, restart bool) {
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = func(s contract.Spec, ext *contract.Extension) ([]contract.Variant, error) {
		vs, err := cpuVariants(s, ext)
		vs[0].CPUCores = inventory.LogicalCPUs
		return vs, err
	}
	e.reopen()
	e.submit(spec("first"))
	e.submit(spec("second"))
	var recorded contract.Snapshot
	func() {
		e.q.planMu.Lock()
		defer e.q.planMu.Unlock()
		e.checkin("a", "s")
		e.checkin("b", "s")
		recorded = e.snapshot()
	}()
	grants := pour.New().Plan(recorded).Starts
	if len(grants) != 2 || grants[0].Machine == grants[1].Machine {
		t.Fatalf("expected two grants: %+v", grants)
	}
	e.tick()
	off := -1
	switch change {
	case "off-first":
		off = 0
	case "off-second":
		off = 1
	}
	if off >= 0 {
		if hs, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: grants[off].Machine, Off: true}); err != nil || !hs.Quiescent {
			t.Fatalf("maintenance must withdraw before another check-in: %+v %v", hs, err)
		}
	}
	doc := "version: 1\nprojects:\n  p: {max_concurrent: 1, max_concurrent_experiments: 0, max_memory_share: 0}\n"
	if _, err := e.q.SetPolicy(e.ctx, []byte(doc), 0); err != nil {
		t.Fatal(err)
	}
	if restart {
		e.reopen()
	}
	// Observe the original grants before allowing a replacement plan.
	offers := 0
	func() {
		e.q.planMu.Lock()
		defer e.q.planMu.Unlock()
		for _, i := range []int{first, 1 - first} {
			st := grants[i]
			inv := inventory
			sample := contract.Sample{At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}}
			short := false
			switch {
			case change == "cpu-first" && i == 0:
				sample.FreeCPUs = 7 // busier processors only slow the start down
			case change == "ram-first" && i == 0:
				sample.Pools[0].FreeBytes, short = 0, true
			case change == "ineligible-first" && i == 0:
				inv.Kind.Arch, short = "arm64", true
			}
			// A stale heartbeat can carry old zeroes. It must neither
			// offer nor consume the grant before the paired report.
			stale := contract.Checkin{Machine: st.Machine, Session: "s", Sample: contract.Sample{At: e.clock.Now(), MemoryStale: true}}
			if reply, err := e.q.Checkin(e.ctx, stale); err != nil || find(reply, contract.ActStart) != nil {
				t.Fatalf("stale delivery: %+v %v", reply, err)
			}
			if i != off && e.job(st.Job).State != contract.StateRunning {
				t.Fatal("stale heartbeat withdrew a pending grant")
			}
			reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: st.Machine, Session: "s", Inventory: &inv, Sample: sample})
			if err != nil {
				t.Fatal(err)
			}
			start := find(reply, contract.ActStart)
			want := i != off && !short
			if (start != nil) != want || start != nil && (start.Ref.Job != st.Job || start.Ref.Attempt != 1) {
				t.Fatalf("grant %d: want offer %t, got %+v", i, want, start)
			}
			if want {
				offers++
				continue
			}
			if short {
				page, err := e.q.Ledger(e.ctx, st.Job, 0, -1, 10)
				must(t, err)
				last := page.Entries[len(page.Entries)-1]
				want := "RAM is short"
				if change == "ineligible-first" {
					want = "can't run linux/amd64/cpu"
				}
				if last.Attempt != 1 || !strings.Contains(last.Reason, want) {
					t.Fatalf("withdrawal lost %q: %+v", want, last)
				}
			}
			hs, err := e.q.HostState(e.ctx, st.Machine)
			j := e.job(st.Job)
			if err != nil || !hs.Quiescent || j.State != contract.StateQueued || j.Losses != 0 || j.InfrastructureRetries != 0 {
				t.Fatalf("grant %d: host %+v job %s losses %d retries %d err %v", i, hs, j.State, j.Losses, j.InfrastructureRetries, err)
			}
		}
	}()
	if offers == 0 {
		// The peer returned first and yielded to a grant that later failed.
		e.tick()
		if find(e.checkin(grants[1].Machine, "s"), contract.ActStart) == nil {
			t.Fatal("withdrawn grant kept the peer from starting after replanning")
		}
	}
}

func wholeDeviceFixture(t *testing.T) (*env, *contract.Inventory, func(uint64, ...contract.AttemptReport) contract.CheckinReply) {
	t.Helper()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"}, CPUCores: 1, Cards: 1, Exclusive: true, FirstRunDevice: 4 << 30, FirstRunHost: 1 << 30}}, nil
	}
	e.reopen()
	inv := inventory
	inv.Kind.Platforms = []string{"cpu", "cuda"}
	inv.Kind.MemoryLayout = "discrete"
	inv.Devices = []contract.Device{{ID: "cuda:0", Identity: "original", Platform: "cuda", MemoryBytes: 8 << 30}}
	check := func(free uint64, reports ...contract.AttemptReport) contract.CheckinReply {
		t.Helper()
		reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, Ledger: "original", LedgerComplete: true, Attempts: reports, Sample: contract.Sample{
			At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}, {Name: "cuda:0", CapacityBytes: 8 << 30, FreeBytes: free}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	return e, &inv, check
}

func TestReservedCheckRefusalKeepsPhysicalIdentity(t *testing.T) {
	t.Parallel()
	e, inv, check := wholeDeviceFixture(t)
	s := spec("check")
	s.ExtensionCheck = []byte(`{"device_identity":"original"}`)
	j := e.submit(s)
	check(7 << 30)
	e.tick()
	first := find(check(7<<30), contract.ActStart)
	if first == nil || first.Launch.DeviceIdentities["cuda:0"] != "original" {
		t.Fatalf("unbound grant: %+v", first)
	}
	check(7<<30, contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused,
		Cause: &contract.Cause{Operation: "launch", Class: "host", Code: "device_unavailable"}})
	e.reopen()
	inv.Devices = slices.Clone(inv.Devices)
	inv.Devices[0].Identity = "replacement"
	check(7 << 30)
	e.tick()
	if st := find(check(7<<30), contract.ActStart); st != nil {
		t.Fatalf("retried on replacement: %+v", st)
	}
	inv.Devices = slices.Clone(inv.Devices)
	inv.Devices[0].Identity = "original"
	check(7 << 30)
	e.tick()
	if st := find(check(7<<30), contract.ActStart); st == nil || st.Ref.Job != j.ID || st.Ref.Attempt <= first.Ref.Attempt {
		t.Fatalf("missing retry on original: %+v", st)
	}
}

// The planner's whole-device decision travels with the attempt: the
// worker's launch and the next pass's running attempt carry it, across a
// reopen, so both apply contract.SharesDevice to the same fact. A launch the
// worker refuses for device state is no host fault: nothing is
// charged and the route's success is not lowered.
func TestWholeDevicesTravelAndDeviceRefusalIsNoHostFault(t *testing.T) {
	t.Parallel()
	e, inv, check := wholeDeviceFixture(t)
	policy := "version: 1\nextension_device_holds:\n  - {machine: m1, identity: sibling, digest: " + strings.Repeat("a", 64) + "}"
	if _, err := e.q.SetPolicy(e.ctx, []byte(policy), 0); err != nil {
		t.Fatal(err)
	}
	j := e.submit(spec("x"))
	check(7 << 30)
	e.tick()
	e.reopen()
	if got := find(check(3<<30), contract.ActStart); got != nil {
		t.Fatalf("offered below the saved peak: %+v", got)
	}
	if got := e.job(j.ID); got.State != contract.StateQueued || got.Losses != 0 {
		t.Fatalf("unreleased device grant: %s losses %d", got.State, got.Losses)
	}
	check(4 << 30)
	e.tick()
	inv.Devices = slices.Clone(inv.Devices)
	inv.Devices[0].Identity = "replacement"
	if st := find(check(4<<30), contract.ActStart); st != nil {
		t.Fatalf("first delivery to a replacement GPU: %+v", st)
	}
	inv.Devices = slices.Clone(inv.Devices)
	inv.Devices[0].Identity = "original"
	check(4 << 30)
	e.tick()
	st := find(check(4<<30), contract.ActStart)
	if st == nil || !st.Launch.WholeDevices || len(st.Launch.Devices) != 1 {
		t.Fatalf("start %+v", st)
	}
	if got := st.Launch.DeviceIdentities["cuda:0"]; got != "original" {
		t.Fatalf("first delivery rebound the grant to %q", got)
	}
	e.reopen()
	if retry := find(check(4<<30), contract.ActStart); retry == nil || retry.Launch.DeviceIdentities["cuda:0"] != "original" {
		t.Fatalf("lost reply changed the physical grant: %+v", retry)
	}
	snap := e.snapshot()
	if len(snap.Machines) != 1 || len(snap.Machines[0].Running) != 1 || !snap.Machines[0].Running[0].Whole {
		t.Fatalf("running %+v", snap.Machines)
	}
	check(7<<30, contract.AttemptReport{Ref: st.Ref, Phase: contract.PhaseRefused, Cause: &contract.Cause{Operation: "launch", Class: "host", Code: "device_busy"}})
	if o := e.lastObs(); o.Outcome != contract.OutcomePlanned {
		t.Fatalf("device refusal learned as %s", o.Outcome)
	}
	if got := e.job(j.ID); got.State.Terminal() || got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatalf("%s losses=%d retries=%d", got.State, got.Losses, got.InfrastructureRetries)
	}
}

func TestLostDeviceStart(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*contract.Inventory){
		"fault":       func(inv *contract.Inventory) { inv.Devices[0].Fault = "offline" },
		"replacement": func(inv *contract.Inventory) { inv.Devices[0].Identity = "other" },
		"lending off": func(inv *contract.Inventory) { inv.Personal, inv.Chassis = true, "laptop" },
	} {
		t.Run(name, func(t *testing.T) {
			e, inv, check := wholeDeviceFixture(t)
			j := e.submit(spec("x"))
			check(7 << 30)
			e.tick()
			first := find(check(7<<30), contract.ActStart)
			if first == nil {
				t.Fatal("missing initial grant")
			}
			inv.Devices = slices.Clone(inv.Devices)
			change(inv)
			if retry := find(check(7<<30), contract.ActStart); retry != nil || custodyHeld(e, first.Ref) {
				t.Fatalf("invalid grant replayed or retained: %+v", retry)
			}
			if got := e.job(j.ID); got.Losses != 0 || got.InfrastructureRetries != 0 {
				t.Fatal("withdrawal charged the job")
			}
		})
	}
}

// Packages without a build for a machine's platform can't install there on a
// retry. Jobs once spent up to 27 attempts repeating the same install.
func TestUnsupportedPackagesAreTriedOncePerMachine(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	offer := func(machine string) *contract.Directive {
		t.Helper()
		e.checkin(machine, machine)
		e.tick()
		return find(e.checkin(machine, machine), contract.ActStart)
	}
	refuse := func(machine string, st *contract.Directive) {
		t.Helper()
		if st == nil {
			t.Fatalf("%s was not offered the job", machine)
		}
		e.checkin(machine, machine, contract.AttemptReport{Ref: st.Ref, Phase: contract.PhaseRefused,
			Cause: &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed,
				DetailCode: contract.BuildDiagnosticPlatform}})
	}
	j := e.submit(spec("x"))
	first := offer("m1")
	e.checkin("m2", "m2")
	refuse("m1", first)
	if got := e.job(j.ID); got.State.Terminal() {
		t.Fatalf("job ended while another machine could run it: %+v", got)
	}
	e.reopen()
	if st := offer("m1"); st != nil {
		t.Fatalf("repeated the install on the same machine: %+v", st)
	}
	refuse("m2", offer("m2"))
	got := e.job(j.ID)
	if got.State != contract.StateFailed || got.DiagnosticCode != contract.BuildDiagnosticPlatform || got.Attempt != 2 ||
		!strings.Contains(got.Reason, "resubmit") {
		t.Fatalf("job every machine refused did not fail with a fix: %+v", got)
	}
}

// Pins no installer can solve once cost a job seven tries in 27 minutes. One
// machine's finding answers for every machine that would install that lock.
func TestUnsolvablePackagesFailOnTheFirstTry(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		otherLock string
		fails     bool
	}{
		"one lock":     {"pins", true},
		"another lock": {"others", false},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Planner = pour.New()
			e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
				on := func(target contract.ExecutionTarget, lock string) contract.Variant {
					return contract.Variant{Target: target, CPUCores: 1, Environment: &contract.EnvironmentRecipe{Key: target.OS + lock,
						Backend: "uv", LockFile: "requirements.txt", Files: map[string][]byte{"requirements.txt": []byte(lock)}}}
				}
				return []contract.Variant{on(contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}, "pins"),
					on(contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "cpu"}, tc.otherLock)}, nil
			}
			e.reopen()
			mac := inventory
			mac.Kind.OS, mac.Kind.Arch = "darwin", "arm64"
			check := func(machine string, inv contract.Inventory, reports ...contract.AttemptReport) *contract.Directive {
				t.Helper()
				reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: machine, Session: "s", Inventory: &inv, Attempts: reports,
					Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}}})
				if err != nil {
					t.Fatal(err)
				}
				return find(reply, contract.ActStart)
			}
			check("m1", inventory)
			j := e.submit(spec("x"))
			e.tick()
			first := check("m1", inventory)
			if first == nil {
				t.Fatal("m1 was not offered the job")
			}
			check("m2", inventory)
			check("mac", mac)
			check("m1", inventory, contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: &contract.Cause{Operation: "environment",
				Class: "host", Code: contract.CauseEnvironmentBuildFailed, DetailCode: contract.BuildDiagnosticUnsolvable, Reason: "pin-a needs a newer Python"}})
			got := e.job(j.ID)
			if got.State.Terminal() != tc.fails {
				t.Fatalf("after one try the job is %s: %+v", got.State, got)
			}
			if tc.fails {
				if got.State != contract.StateFailed || got.Attempt != 1 || got.DiagnosticCode != contract.BuildDiagnosticUnsolvable || !strings.Contains(got.Reason, "pin-a needs a newer Python. Change the pinned packages") {
					t.Fatalf("the failure doesn't say what to fix: %+v", got)
				}
				return
			}
			e.tick()
			if st := check("m2", inventory); st != nil {
				t.Fatalf("tried the same lock on another machine: %+v", st)
			}
			if st := check("mac", mac); st == nil {
				t.Fatal("the variant with another lock was not tried")
			}
		})
	}
}

func TestPlannedLaunchRefusalDoesNotChargeTheJob(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("x"))
	for _, code := range []string{contract.CauseDarwinJobAccountUnavailable, contract.CauseDarwinJobAccountUnavailable, contract.CauseContactLost, contract.CauseContactLost} {
		r := e.start("m1", "s1")
		e.checkin("m1", "s1", contract.AttemptReport{Ref: r, Phase: contract.PhaseRefused,
			Cause: &contract.Cause{Operation: "launch", Class: "host", Code: code}})
		if o := e.lastObs(); o.Outcome != contract.OutcomePlanned {
			t.Fatalf("refusal learned as %s", o.Outcome)
		}
		if got := e.job(j.ID); got.State.Terminal() || got.Losses != 0 || got.InfrastructureRetries != 0 {
			t.Fatalf("%s losses=%d retries=%d", got.State, got.Losses, got.InfrastructureRetries)
		}
		if got := e.job(j.ID); code == contract.CauseContactLost && (got.ExecutionCause == nil || got.ExecutionCause.Code != code) {
			t.Fatalf("the job doesn't say why it went back: %+v", got.ExecutionCause)
		}
	}
	// The launcher found contact lost after the start was reported.
	r := e.start("m1", "s1")
	code := 125
	if err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: r, Machine: "m1", Session: "s1", ExitCode: &code, Released: true,
		Outcome: contract.OutcomeHostFault, Cause: &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseContactLost}}); err != nil {
		t.Fatal(err)
	}
	if got := e.job(j.ID); got.State.Terminal() || got.Losses != 0 || got.InfrastructureRetries != 0 || e.lastObs().Outcome != contract.OutcomePlanned {
		t.Fatalf("%s losses=%d retries=%d, learned %s", got.State, got.Losses, got.InfrastructureRetries, e.lastObs().Outcome)
	}
}

type waitCompletion struct {
	ID         string `json:"job_id"`
	Hold       *contract.Hold
	PieceHolds []contract.PieceHold `json:"piece_holds"`
	Next       string
}

// Capture real completion posts, including after the queue is reopened.
func waitReceiver(t *testing.T, e *env) func() map[string]waitCompletion {
	t.Helper()
	events := make(chan waitCompletion, 2)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event waitCompletion
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			t.Error(err)
		}
		events <- event
	}))
	t.Cleanup(receiver.Close)
	if err := e.q.SetReceiver(e.ctx, "p", "fixture", contract.Receiver{URL: receiver.URL}); err != nil {
		t.Fatal(err)
	}
	return func() map[string]waitCompletion {
		t.Helper()
		ctx, cancel := context.WithTimeout(e.ctx, 5*time.Second)
		done := make(chan error, 1)
		allow := []string{receiver.Listener.Addr().(*net.TCPAddr).IP.String()}
		go func() { done <- api.Deliver(ctx, e.q, "", allow, e.clock) }()
		defer func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}()
		seen := map[string]waitCompletion{}
		for range 2 {
			select {
			case event := <-events:
				if !strings.Contains(event.Next, "after all reported blockers clear, resubmit") ||
					!strings.Contains(event.Next, "--supersedes "+event.ID) || strings.Contains(event.Next, "it starts") {
					t.Errorf("completion action for %s: %s", event.ID, event.Next)
				}
				seen[event.ID] = event
			case <-ctx.Done():
				t.Fatal("missing completion", seen)
			}
		}
		return seen
	}
}

func submitExpiring(t *testing.T, e *env, s contract.Spec, at time.Time) contract.Job {
	t.Helper()
	s.Advanced = &contract.Advanced{GiveUpAt: &at}
	j, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s, NotifyTarget: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestWaitRecordAcrossSurfaces(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code  string
		owner contract.Owner
	}{
		{contract.ReasonDarwinRepair, contract.OwnerMycelium},
		{contract.ReasonDarwinJobCleanup, contract.OwnerOperator},
		{contract.ReasonCantRunAnywhere, contract.OwnerYou},
	} {
		t.Run(tc.code, func(t *testing.T) {
			e := darwinEnv(t)
			deliver := waitReceiver(t, e)
			deadline := t0.Add(time.Minute)
			single := submitExpiring(t, e, spec("single"), deadline)
			parent := submitExpiring(t, e, fanOutSpec(), deadline)
			inv := inventory
			sample := contract.Sample{At: t0, FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}}
			if tc.owner != contract.OwnerYou {
				inv.Kind.OS, inv.Kind.Arch, inv.DarwinJobSlots = "darwin", "arm64", 1
				sample.DarwinJobsUnavailable = []contract.AttemptRef{{}}
				sample.DarwinRepair = contract.DarwinRepair{Operation: "delete", Repeated: tc.owner == contract.OwnerOperator, RetryAt: t0.Add(time.Hour)}
			}
			if _, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "fixture", Session: "s1", Inventory: &inv, Sample: sample}); err != nil {
				t.Fatal(err)
			}
			e.tick()
			want := e.job(single.ID).Hold
			if want == nil || want.Code != tc.code || want.Owner != tc.owner || want.Detail == "" || want.Next == "" ||
				(want.Deadline != nil) != (tc.owner == contract.OwnerMycelium) {
				t.Fatalf("invalid diagnosis: %+v", want)
			}
			pieces := []contract.PieceHold{{Count: 2, Hold: *want}}
			check := func(surface, id string, h *contract.Hold, groups []contract.PieceHold) {
				t.Helper()
				if id == parent.ID {
					if !reflect.DeepEqual(groups, pieces) {
						t.Errorf("%s parent: %+v, want %+v", surface, groups, pieces)
					}
				} else if !reflect.DeepEqual(h, want) {
					t.Errorf("%s %s: %+v, want %+v", surface, id, h, want)
				}
			}
			srv := httptest.NewServer(api.Handler(e.q, e.blobs, api.Options{Token: "fixture"}))
			defer srv.Close()
			c, err := client.New(client.Config{Queue: srv.URL, Token: "fixture"})
			if err != nil {
				t.Fatal(err)
			}
			ids := append([]string{single.ID, parent.ID}, parent.FanOut.Children...)
			for _, id := range ids {
				for _, view := range []string{"status", "wait"} {
					j, err := c.Job(e.ctx, id, view)
					if err != nil {
						t.Fatal(err)
					}
					check(view, id, j.Hold, j.PieceHolds)
				}
			}
			batch, err := c.Wait(e.ctx, contract.WaitRequest{IDs: ids})
			if err != nil || len(batch.Jobs) != len(ids) {
				t.Fatalf("batch: %+v %v", batch, err)
			}
			if !batch.QueueTime.Equal(e.clock.Now()) {
				t.Fatalf("batch queue time: got %v, want %v", batch.QueueTime, e.clock.Now())
			}
			for _, row := range batch.Jobs {
				check("batch", row.ID, row.Hold, row.PieceHolds)
			}
			var fleet contract.CompactStatus
			if err := c.Call(e.ctx, "GET", "/api/status", nil, &fleet); err != nil {
				t.Fatal(err)
			}
			if len(fleet.Jobs) != len(ids) || tc.owner == contract.OwnerOperator && !strings.HasPrefix(fleet.Detail, "attention:") {
				t.Fatalf("fleet: %+v", fleet)
			}
			for _, row := range fleet.Jobs {
				check("fleet", row.ID, row.Hold, row.PieceHolds)
			}
			if tc.owner != contract.OwnerYou && !strings.Contains(fleet.Machines[0].Detail, want.Detail) {
				t.Errorf("fleet machine lost the cleanup diagnosis: %+v", fleet.Machines)
			}
			var health contract.HealthReport
			if err := c.Call(e.ctx, "GET", "/api/health", nil, &health); err != nil {
				t.Fatal(err)
			}
			if len(health.Waiting) != len(ids) {
				t.Fatalf("health: %+v", health)
			}
			for _, row := range health.Waiting {
				check("health", row.ID, row.Hold, row.PieceHolds)
			}
			e.clock.Advance(time.Minute)
			e.tick()
			e.reopen()
			events := deliver()
			for _, id := range []string{single.ID, parent.ID} {
				event := events[id]
				check("completion", id, event.Hold, event.PieceHolds)
				if event.ID != id || event.Next == want.Next {
					t.Errorf("completion for %s: %+v", id, event)
				}
			}
		})
	}
}

func TestGiveUpUpstreamAndMixedPieceHolds(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	deliver := waitReceiver(t, e)
	producer := spec("produce")
	producer.Outputs = map[string]string{"out": "out"}
	source := e.submit(producer)
	run := e.start("m1", "s1")
	dependency := &contract.PieceDependency{Job: source.ID, Outputs: map[string]string{"in": "out"}}
	one, split := spec("consume"), fanOutSpec()
	one.After, split.After = dependency, dependency
	split.Needs.Tools = []string{"missing-tool"}
	deadline := t0.Add(time.Second)
	single := submitExpiring(t, e, one, deadline)
	parent := submitExpiring(t, e, split, deadline)
	first, second := parent.FanOut.Children[0], parent.FanOut.Children[1]
	// The first piece expires waiting for the producer. The other resumes
	// after acceptance and expires waiting for a compatible machine.
	if _, err := e.q.Pause(e.ctx, second, contract.PauseJobRequest{Reason: "hold", Until: tptr(deadline.Add(time.Second))}); err != nil {
		t.Fatal(err)
	}
	e.tick()
	e.clock.Advance(time.Second)
	e.tick()
	upstream := e.job(single.ID).Hold
	if upstream == nil || upstream.Code != contract.ReasonUpstream || !strings.Contains(upstream.Next, "it starts") {
		t.Fatalf("upstream hold: %+v", upstream)
	}
	e.blobs.add(ref(7))
	if err := e.complete("m1", "s1", run, true, "", contract.FileManifest{"out": ref(7)}); err != nil {
		t.Fatal(err)
	}
	// The worker has checked PATH and confirmed the required tool is absent.
	inv := inventory
	inv.ToolsAsked = split.Needs.Tools
	e.checkinInventory(e.clock.Now(), "m1", "s1", inv)
	e.clock.Advance(time.Second)
	e.tick()
	blocked := e.job(second).Hold
	if blocked == nil || blocked.Code != contract.ReasonCantRunAnywhere {
		t.Fatalf("second wait: %+v", blocked)
	}
	e.tick()
	e.reopen()
	events := deliver()
	if !reflect.DeepEqual(events[single.ID].Hold, upstream) || !reflect.DeepEqual(e.job(first).Hold, upstream) {
		t.Fatalf("lost upstream wait: %+v", events)
	}
	want := []contract.PieceHold{{Count: 1, Hold: *upstream}, {Count: 1, Hold: *blocked}}
	if got := events[parent.ID].PieceHolds; !reflect.DeepEqual(got, want) {
		t.Fatalf("expired parent: %+v, want %+v", got, want)
	}
	batch, err := e.q.Wait(e.ctx, contract.WaitRequest{IDs: []string{single.ID, parent.ID}})
	if err != nil || len(batch.Jobs) != 2 {
		t.Fatalf("terminal wait: %+v %v", batch, err)
	}
	for _, row := range batch.Jobs {
		if row.Next != events[row.ID].Next || e.job(row.ID).Next != row.Next {
			t.Errorf("recovery differs across wait, completion and status: %+v", row)
		}
	}
	srv := httptest.NewServer(api.Handler(e.q, e.blobs, api.Options{Token: "fixture"}))
	defer srv.Close()
	c, err := client.New(client.Config{Queue: srv.URL, Token: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{"detail=full", "jobs=all"} {
		var history contract.CompactStatus
		if err := c.Call(e.ctx, "GET", "/api/status?"+query, nil, &history); err != nil {
			t.Fatal(err)
		}
		for _, job := range batch.Jobs {
			i := slices.IndexFunc(history.Jobs, func(row contract.CompactJob) bool { return row.ID == job.ID })
			if i < 0 {
				t.Fatalf("%s missing %s", query, job.ID)
			}
			row := history.Jobs[i]
			if row.Reason != job.Reason || row.Next != job.Next || !reflect.DeepEqual(row.Hold, job.Hold) || !reflect.DeepEqual(row.PieceHolds, job.PieceHolds) {
				t.Errorf("%s history: %+v, want terminal wait %+v", query, row, job)
			}
		}
	}
}

func TestFanOutHealthMatchesStatusAndWaitWhileOnePieceRuns(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := fanOutSpec()
	s.FanOut.MaxConcurrency = 1000
	parent := e.submit(s)
	e.start("m1", "s1")
	e.tick()
	srv := httptest.NewServer(api.Handler(e.q, e.blobs, api.Options{Token: "fixture"}))
	defer srv.Close()
	c, err := client.New(client.Config{Queue: srv.URL, Token: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	status, err := c.Job(e.ctx, parent.ID, "status")
	if err != nil || status.Reason != "0/2 pieces accepted, 1 running, 1 queued" || len(status.PieceHolds) != 1 {
		t.Fatalf("mixed parent: %q %+v %v", status.Reason, status.PieceHolds, err)
	}
	batch, err := c.Wait(e.ctx, contract.WaitRequest{IDs: []string{parent.ID}})
	if err != nil || len(batch.Jobs) != 1 {
		t.Fatalf("batch: %+v %v", batch, err)
	}
	for _, path := range []string{"/api/health", "/api/health?project=p"} {
		var health contract.HealthReport
		if err := c.Call(e.ctx, "GET", path, nil, &health); err != nil {
			t.Fatal(err)
		}
		i := slices.IndexFunc(health.Waiting, func(row contract.WaitState) bool { return row.ID == parent.ID })
		if i < 0 {
			t.Fatalf("%s missing parent: %+v", path, health.Waiting)
		}
		for _, row := range []contract.WaitState{health.Waiting[i], batch.Jobs[0]} {
			if row.Reason != status.Reason || !reflect.DeepEqual(row.PieceHolds, status.PieceHolds) {
				t.Errorf("%s disagrees with status: %+v", path, row)
			}
		}
	}
}

func darwinEnv(t *testing.T) *env {
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = func(s contract.Spec, ext *contract.Extension) ([]contract.Variant, error) {
		variants, err := sizedVariants(s, ext)
		variants[0].Target.OS, variants[0].Target.Arch = "darwin", "arm64"
		return variants, err
	}
	e.reopen()
	return e
}

func TestDarwinJobAccountReleasedBeforeResultUploadCompletes(t *testing.T) {
	t.Parallel()
	e := darwinEnv(t)
	inv := inventory
	inv.Kind.OS, inv.Kind.Arch = "darwin", "arm64"
	inv.DarwinJobSlots = 1
	checkin := func(unavailable []contract.AttemptRef, reports ...contract.AttemptReport) contract.CheckinReply {
		t.Helper()
		sample := contract.Sample{At: e.clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}},
			FreeCPUs: 8, DarwinJobsUnavailable: unavailable}
		reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "mac", Session: "s1", Inventory: &inv, Sample: sample, Attempts: reports})
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	first := e.submit(spec("first"))
	checkin(nil)
	e.tick()
	start := find(checkin(nil), contract.ActStart)
	if start == nil || start.Ref.Job != first.ID {
		t.Fatalf("first plain job was not placed: %v", start)
	}
	checkin(nil, running(start.Ref))
	second := e.submit(spec("second"))
	e.tick()
	if got := find(checkin(nil, running(start.Ref)), contract.ActStart); got != nil {
		t.Fatalf("second job was offered a running job's account: %+v", got)
	}
	exit := contract.AttemptReport{Ref: start.Ref, Phase: contract.PhaseExited, Started: true, StartedAt: &t0}
	quarantine := []contract.AttemptRef{start.Ref}
	checkin(quarantine, exit)
	e.tick()
	if got := find(checkin(quarantine, exit), contract.ActStart); got != nil {
		t.Fatalf("second job was offered a quarantined account: %+v", got)
	}
	checkin(nil, exit)
	e.tick()
	got := find(checkin(nil, exit), contract.ActStart)
	if got == nil || got.Ref.Job != second.ID || e.job(first.ID).State.Terminal() {
		t.Fatalf("a clean account should admit the next job while the first result is pending: %+v", got)
	}
}

// An opaque setup failure stays a host fault. Try another eligible host
// before retrying the first, and record the loss even though the command
// never started.
func TestEnvironmentBuildHostFailureRoutesElsewhere(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	s := spec("x")
	s.Class = "production"
	j := e.submit(s)
	e.checkin("m1", "s1")
	e.tick()
	first := find(e.checkin("m1", "s1"), contract.ActStart)
	if first == nil {
		t.Fatal("first machine was not offered the job")
	}
	e.checkin("m2", "s2")
	refuse := func(machine, session string, st *contract.Directive) {
		e.checkin(machine, session, contract.AttemptReport{Ref: st.Ref, Phase: contract.PhaseRefused,
			Cause: &contract.Cause{Operation: "environment", Class: "host", Code: "environment_failed"}})
	}
	refuse("m1", "s1", first)
	e.tick()
	if st := find(e.checkin("m1", "s1"), contract.ActStart); st != nil {
		t.Fatalf("reoffered to the failed machine: %+v", st)
	}
	second := find(e.checkin("m2", "s2"), contract.ActStart)
	if second == nil {
		t.Fatal("second machine was not offered the job")
	}
	refuse("m2", "s2", second)
	e.tick()
	if st := find(e.checkin("m1", "s1"), contract.ActStart); st != nil {
		t.Fatalf("first machine was offered the failed build again at once: %+v", st)
	}
	e.clock.Advance(contract.EnvironmentRetryDelay)
	e.checkin("m1", "s1")
	e.tick()
	third := find(e.checkin("m1", "s1"), contract.ActStart)
	if third == nil {
		t.Fatal("first route was not offered again")
	}
	refuse("m1", "s1", third)
	if got := e.job(j.ID); got.State.Terminal() || got.Losses != 3 || got.InfrastructureRetries != 3 || got.Starts != 0 {
		t.Fatalf("unexpected setup refusal history: %+v", got)
	}
	r := e.start("m2", "s2")
	if r.Job != j.ID || r.Attempt != 4 {
		t.Fatalf("unexpected replacement: %+v", r)
	}
	if err := e.complete("m2", "s2", r, true, contract.OutcomeAccepted, nil); err != nil {
		t.Fatal(err)
	}
	if got := e.job(j.ID); got.State != contract.StateSucceeded {
		t.Fatalf("replacement did not succeed: %+v", got)
	}
}

func TestHeadroomRefusalKeepsRetryBudget(t *testing.T) {
	t.Parallel()
	for _, cause := range []*contract.Cause{
		{Operation: "environment", Class: "host", Code: contract.CauseDiskHeadroom, Reason: "waiting for host headroom"},
		{Operation: "environment", Class: "host", Code: contract.CauseMemoryHeadroom, Reason: "waiting for host headroom"},
		// The worker's scratch-space check runs before it has an attempt spool.
		{Operation: "staging", Class: "storage_full", Code: contract.CauseDiskHeadroom},
	} {
		t.Run(cause.Operation+"/"+cause.Code, func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Planner = pour.New()
			e.reopen()
			s := spec("x")
			s.Class = "production"
			j := e.submit(s)
			e.checkin("m1", "s1")
			e.tick()
			st := find(e.checkin("m1", "s1"), contract.ActStart)
			if st == nil {
				t.Fatal("machine was not offered the job")
			}
			reply := e.checkin("m1", "s1", contract.AttemptReport{Ref: st.Ref, Phase: contract.PhaseRefused, Cause: cause})
			if retry := find(reply, contract.ActStart); retry != nil {
				t.Fatalf("immediately retried on the machine waiting for headroom: %+v", retry)
			}
			got := e.job(j.ID)
			if got.State != contract.StateQueued || got.InfrastructureRetries != 0 || got.Losses != 0 || got.Starts != 0 ||
				got.ExecutionCause == nil || *got.ExecutionCause != *cause {
				t.Fatalf("headroom refusal state %s, retries %d, losses %d, starts %d, cause %+v",
					got.State, got.InfrastructureRetries, got.Losses, got.Starts, got.ExecutionCause)
			}
			if cause.Code == contract.CauseMemoryHeadroom {
				e.checkin("m2", "s2")
				e.tick()
				if retry := find(e.checkin("m2", "s2"), contract.ActStart); retry == nil || retry.Ref.Job != j.ID {
					t.Fatalf("available peer was not offered the job during the wait: %+v", retry)
				}
				return
			}
			e.reopen()
			e.checkin("m1", "s1")
			e.tick()
			if retry := find(e.checkin("m1", "s1"), contract.ActStart); retry != nil {
				t.Fatal("the headroom wait did not survive a queue restart")
			}
			got = e.job(j.ID)
			if got.ExecutionCause == nil || *got.ExecutionCause != *cause || got.Hold == nil || got.Hold.Scope != "m1" ||
				!strings.Contains(got.Hold.Detail, cmp.Or(cause.Reason, cause.Code)) || e.lastObs().Outcome != contract.OutcomePlanned {
				t.Fatalf("after restart: cause %+v, hold %+v, observation %s", got.ExecutionCause, got.Hold, e.lastObs().Outcome)
			}
			e.clock.Advance(time.Minute)
			e.checkin("m1", "s1")
			e.tick()
			if retry := find(e.checkin("m1", "s1"), contract.ActStart); retry != nil {
				t.Fatalf("worker was offered the job without a new disk reading: %+v", retry)
			}
		})
	}
}

func TestEnvironmentHeadroomWaitPausesStartWindow(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	s := spec("x")
	s.Class, s.StartWindow = "production", "30s"
	j := e.submit(s)
	e.checkin("m1", "s1")
	e.tick()
	st := find(e.checkin("m1", "s1"), contract.ActStart)
	if st == nil {
		t.Fatal("machine was not offered the job")
	}
	e.checkin("m1", "s1", contract.AttemptReport{Ref: st.Ref, Phase: contract.PhaseRefused,
		Cause: &contract.Cause{Operation: "environment", Class: "storage_full", Code: contract.CauseDiskHeadroom}})
	e.tick()
	e.clock.Advance(31 * time.Second)
	e.checkin("m1", "s1")
	e.tick()
	if got := e.job(j.ID); got.State != contract.StateQueued || got.InfrastructureRetries != 0 {
		t.Fatalf("after the start window: state %s, diagnostic %q, retries %d", got.State, got.DiagnosticCode, got.InfrastructureRetries)
	}
}

func TestDeviceMinimumSurvivesQueueUpgrade(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	// The old compiler offered the CPU at index zero despite the minimum.
	e.checkin("worker", "session")
	s := spec("compute")
	s.Needs = contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu", "cuda"}}, MinDeviceMemoryGB: 8}
	j := e.submit(s)
	e.tick()
	if got := e.job(j.ID); got.Attempt != 1 {
		t.Fatalf("missing unsent CPU grant: %+v", got)
	}
	e.cfg.Variants = buildenv.Variants
	e.reopen()
	if start := find(e.checkin("worker", "session"), contract.ActStart); start != nil {
		t.Fatalf("restored CPU grant bypassed the device minimum: %+v", start.Launch.Variant)
	}
	e.tick()
	if got := e.job(j.ID); got.Attempt != 1 || got.Starts != 0 || got.Losses != 0 || !got.ReleaseConfirmed {
		t.Fatalf("unsafe grant not retired cleanly: %+v", got)
	}
}

func TestEnvironmentCoverageAcrossPlacement(t *testing.T) {
	t.Parallel()
	linux := inventory
	mac := inventory
	mac.Kind.OS, mac.Kind.Arch, mac.Sandbox = "darwin", "arm64", []string{"seatbelt"}
	for _, tc := range []struct {
		name           string
		backend, lock  string
		files          map[string][]byte
		linuxOK, macOK bool
	}{
		{"uv", "uv", "uv.lock", map[string][]byte{
			"uv.lock":        []byte("version = 1\nsupported-markers = [\"sys_platform == 'darwin' and platform_machine == 'arm64'\"]"),
			"pyproject.toml": []byte("[project]\nname = 'fixture'\nversion = '1.0'"),
		}, false, true},
		{"unknown uv", "uv", "uv.lock", map[string][]byte{
			"uv.lock":        []byte("version = 1\nsupported-markers = [\"python_version >= '3.12'\"]"),
			"pyproject.toml": []byte("[project]\nname = 'fixture'\nversion = '1.0'"),
		}, true, true},
		{"pixi", "pixi", "pixi.lock", map[string][]byte{
			"pixi.toml": []byte("[workspace]\nplatforms = ['linux-64']"),
			"pixi.lock": []byte("version: 7\nenvironments: {}\npackages: []"),
		}, true, false},
		{"node", "npm", "package-lock.json", map[string][]byte{
			"package.json":      []byte("{}"),
			"package-lock.json": []byte(`{"lockfileVersion":3,"packages":{}}`),
			"pixi.toml":         []byte("[workspace]"),
			"pixi.lock":         []byte("version: 7\nenvironments: {default: {packages: {linux-64: []}}}\npackages: []"),
		}, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := spec("true")
			s.Environment = contract.Environment{Backend: tc.backend, LockFile: tc.lock, Files: tc.files}
			if tc.backend == "uv" {
				s.Environment.Python = "3.12"
			}
			variants, err := buildenv.Variants(s, nil)
			must(t, err)
			buildenv.ApplyLockTargets(variants, buildenv.FrozenLockTargets(s))
			j := contract.JobView{ID: "job", Project: s.Project, Class: s.EffectiveClass(), State: contract.StateQueued,
				Ready: true, Queued: t0, Variants: variants, Work: "fixture"}
			for _, laptop := range []struct {
				inv  contract.Inventory
				want bool
			}{{linux, tc.linuxOK}, {mac, tc.macOK}} {
				t.Run(laptop.inv.Kind.OS, func(t *testing.T) {
					m := contract.MachineView{ID: "laptop", Inventory: laptop.inv, Fresh: true, Lending: true, Role: "node",
						Sample: contract.Sample{At: t0, FreeCPUs: 8,
							Pools: []contract.Pool{{Name: "ram", CapacityBytes: laptop.inv.RAMBytes, FreeBytes: 30 << 30}}}}
					snapshot := contract.Snapshot{Now: t0, Machines: []contract.MachineView{m}, Jobs: []contract.JobView{j}}
					preview := previewSpec(t, contract.View{At: t0, Machines: snapshot.Machines}, s)
					if len(preview.Targets) != 1 || preview.Targets[0].Eligible != laptop.want {
						t.Fatalf("preview: %+v", preview)
					}
					planner := pour.New()
					plan := planner.Plan(snapshot)
					if (len(plan.Starts) == 1) != laptop.want {
						t.Fatalf("plan starts: %+v, reasons: %+v", plan.Starts, plan.Reasons)
					}
					if got := allowsEnvironment(&m.Inventory, variants[0]); got != laptop.want {
						t.Fatalf("environment admission = %v, want %v", got, laptop.want)
					}
					start := contract.Start{Job: j.ID, Variant: 0, Machine: m.ID}
					if laptop.want {
						start = plan.Starts[0]
					}
					delivery := planner.(contract.Deliverer).Delivery(t0, snapshot.Policy, m, snapshot.Jobs)
					if reason, _ := delivery.Check(start); (reason == "") != laptop.want ||
						!laptop.want && reason != preview.Targets[0].Reason {
						t.Fatalf("delivery %q disagreed with preview %q", reason, preview.Targets[0].Reason)
					}

					// Check the same route when it needs an isolated build
					// before a grant and the worker can prepare it.
					cold := j
					cold.Variants = slices.Clone(variants)
					image := *cold.Variants[0].Environment
					image.ImageKey = image.Key
					cold.Variants[0].Environment = &image
					m.Inventory.IsolatedEnvironmentBuilds = "ready"
					m.Prewarm, m.SetupPermits = true, 1
					m.Sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true,
						TotalBytes: 100 << 30, FreeBytes: 80 << 30, RoomBytes: 80 << 30, LentBytes: 100 << 30}}
					snapshot.Machines[0], snapshot.Jobs[0] = m, cold
					coldPlan := planner.Plan(snapshot)
					delivery = planner.(contract.Deliverer).Delivery(t0, snapshot.Policy, m, snapshot.Jobs)
					if built, staged := coldPlan.Build(m.ID, image.Key) != nil, delivery.CanStage(cold, image.Key); built != laptop.want || staged != laptop.want {
						t.Fatalf("preparation planned=%v deliverable=%v, want %v", built, staged, laptop.want)
					}
				})
			}
		})
	}
}

func TestFrozenLockCoveragePersistsForNewFanOutOnly(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("true")
	s.Environment = contract.Environment{Backend: "pixi", LockFile: "pixi.lock", Files: map[string][]byte{
		"pixi.toml": []byte("[workspace]\nplatforms = ['osx-arm64']"),
		"pixi.lock": []byte("version: 7\nenvironments: {}\npackages: []"),
	}}
	oldSpec, err := s.PrepareJob()
	must(t, err)
	old := &store.Job{ID: "before-upgrade", Spec: oldSpec, State: contract.StateQueued, Queued: t0, WaitingSince: t0}
	must(t, e.q.write(func(tx *store.Tx) error { return tx.PutJob(old) }))
	e.cfg.Variants = buildenv.Variants
	e.reopen()

	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	s.SubmissionKey = "platform-coverage"
	job := e.submit(s)
	linux := contract.ExecutionTarget{OS: "linux", Arch: "arm64", Platform: "cpu"}
	mac := contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "cpu"}
	check := func() {
		t.Helper()
		e.q.mu.RLock()
		defer e.q.mu.RUnlock()
		for _, id := range append([]string{job.ID}, e.q.jobs[job.ID].Children...) {
			vs := e.q.variants[id]
			if len(vs) != 1 || vs[0].EnvironmentBlocker(linux) == "" || vs[0].EnvironmentBlocker(mac) != "" {
				t.Fatalf("wrong frozen coverage for %s: %+v", id, vs)
			}
		}
		vs := e.q.variants[old.ID]
		if len(vs) != 1 || vs[0].EnvironmentBlocker(linux) != "" || vs[0].EnvironmentBlocker(mac) != "" {
			t.Fatalf("legacy job eligibility changed: %+v", vs)
		}
	}
	check()
	e.reopen()
	if retry := e.submit(s); retry.ID != job.ID {
		t.Fatalf("restored submission key changed %s to %s", job.ID, retry.ID)
	}
	check()
}

func TestNPMGrantReplaysOnlyItsSavedVariantAfterUpgrade(t *testing.T) {
	t.Parallel()
	for _, osName := range []string{"linux", "darwin"} {
		t.Run(osName, func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Planner = pour.New()
			e.cfg.Variants = func(s contract.Spec, _ *contract.Extension) ([]contract.Variant, error) {
				var vs []contract.Variant
				for _, target := range s.Targets {
					vs = append(vs, contract.Variant{Target: target, CPUCores: 1})
				}
				return vs, nil
			}
			e.reopen()
			inv := inventory
			inv.Kind.OS = osName
			inv.Sandbox = []string{"bwrap"}
			if osName == "darwin" {
				inv.Sandbox = []string{"seatbelt"}
			}
			checkin := func() contract.CheckinReply {
				t.Helper()
				reply, err := e.q.Checkin(e.ctx, contract.Checkin{
					Machine: "worker", Session: "worker-session", Inventory: &inv,
					Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8,
						Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}},
				})
				if err != nil {
					t.Fatal(err)
				}
				return reply
			}
			s := spec("node")
			s.Targets = []contract.ExecutionTarget{{OS: "darwin", Platform: "cpu"}}
			if osName == "linux" {
				s.Targets = append(s.Targets, contract.ExecutionTarget{OS: "linux", Platform: "cpu"})
			}
			s.Environment = contract.Environment{Backend: "npm", LockFile: "package-lock.json", Files: map[string][]byte{
				"package.json":      []byte(`{}`),
				"package-lock.json": []byte(`{"lockfileVersion":3,"packages":{}}`),
				"pixi.toml":         []byte("[workspace]"),
				"pixi.lock":         []byte("version: 6\nenvironments:\n  default:\n    channels: []\n    packages: {linux-64: []}\npackages: []"),
			}}
			checkin()
			j := e.submit(s)
			e.tick()
			if got := e.job(j.ID); got.Attempt != 1 {
				t.Fatalf("legacy planner did not create an unsent grant: %+v", got)
			}
			e.cfg.Variants = buildenv.Variants
			e.reopen()
			st := find(checkin(), contract.ActStart)
			e.tick()
			if osName == "linux" {
				if st == nil || !st.Launch.Variant.ProjectNPM() || st.Launch.Variant.Target.OS != "linux" {
					t.Fatalf("updated worker did not receive its locked variant: %+v", st)
				}
			} else if got := e.job(j.ID); got.DiagnosticCode != "job_platform_invalid" || got.Losses != 0 {
				t.Fatalf("invalid unseen grant did not settle as a recipe error: %+v", got)
			}
		})
	}
}

func TestPreparationDoesNotReplayOfferAgainstRAMRefusal(t *testing.T) {
	t.Parallel()
	const key = "recipe"
	q := &Queue{plan: contract.Plan{
		Builds: map[string][]*contract.Build{"m1": {{Recipe: &contract.EnvironmentRecipe{Key: key}, Lead: "lead"}}},
	}}
	m := &store.Machine{ID: "m1", Inventory: inventory}
	c := contract.Checkin{Prewarm: true, Sample: contract.Sample{At: t0.Add(time.Second), FreeCPUs: 8,
		Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 << 30, FreeBytes: 12 << 30}}},
		Environments: map[string]contract.EnvironmentPreparation{key: {
			State: contract.EnvironmentFailed, RetryRAM: &contract.BuildRAMWait{At: t0, Room: 12 << 30},
		}},
	}
	w := &txn{now: c.Sample.At}
	if builds := q.selectedBuilds(w, m, c, false); len(builds) != 0 {
		t.Fatalf("replayed a stale plan without enough RAM to retry %+v", builds)
	}
	c.Sample.Pools[0].FreeBytes++
	if builds := q.selectedBuilds(w, m, c, false); len(builds) != 1 {
		t.Fatalf("fresh evidence of improved RAM did not reopen preparation: %+v", builds)
	}
}

func TestQueuedJobsKeepTheirActiveBuildDuringSetupHold(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	const recipe = "shared-recipe"
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return []contract.Variant{{
			Target:   contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"},
			CPUCores: 1, Cards: 1, MinDeviceBytes: 1 << 30, Extension: "fixture-extension",
			Environment: &contract.EnvironmentRecipe{Key: recipe, Backend: "npm", LockFile: "package-lock.json"},
		}}, nil
	}
	e.reopen()
	inv := inventory
	inv.Kind.Platforms = []string{"cpu", "cuda"}
	inv.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 8 << 30}}
	check := func(report contract.EnvironmentPreparation) contract.CheckinReply {
		t.Helper()
		environments := map[string]contract.EnvironmentPreparation{}
		if report.State != "" {
			environments[recipe] = report
		}
		reply, err := e.q.Checkin(e.ctx, contract.Checkin{
			Machine: "m1", Session: "s1", Inventory: &inv, Prewarm: true, PrewarmReceipts: true, Environments: environments,
			Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{
				{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30},
				{Name: "cuda:0", CapacityBytes: 8 << 30, FreeBytes: 8 << 30},
			}},
		})
		must(t, err)
		return reply
	}
	empty := contract.EnvironmentPreparation{}
	check(empty)
	first, second := e.submit(spec("one")), e.submit(spec("two"))
	for attempt := 1; attempt <= 2; attempt++ {
		e.tick()
		offer := check(empty)
		if offer.PrepareKey != recipe || offer.PrepareID == "" {
			t.Fatalf("build %d not offered: %+v", attempt, offer)
		}
		e.clock.Advance(time.Second)
		check(contract.EnvironmentPreparation{State: contract.EnvironmentBuilding, PrepareID: offer.PrepareID})
		e.tick()
		check(contract.EnvironmentPreparation{
			State: contract.EnvironmentFailed, PrepareID: offer.PrepareID,
			Cause: &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed,
				DetailCode: contract.BuildDiagnosticNetwork, Reason: contract.BuildDiagnosticReason(contract.BuildDiagnosticNetwork)},
		})
		e.tick()
		for _, id := range []string{first.ID, second.ID} {
			if losses := e.job(id).Losses; losses != attempt {
				t.Errorf("job %s has %d losses after build %d", id, losses, attempt)
			}
		}
		e.clock.Advance(contract.EnvironmentRetryDelay + time.Second)
		check(empty)
	}
}

func TestBackgroundBuildFailureHistorySurvivesQueueRestart(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return []contract.Variant{{
			Target:   contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"},
			CPUCores: 1, Cards: 1, MinDeviceBytes: 1 << 30,
			Extension:           "fixture-extension",
			Environment:         &contract.EnvironmentRecipe{Key: "main-recipe"},
			SidecarEnvironments: []contract.EnvironmentRecipe{{Key: "locked-recipe", Backend: "npm", LockFile: "package-lock.json"}},
		}}, nil
	}
	e.reopen()
	hosts := []string{"m1", "m2", "m3", "m4"}
	inv := inventory
	inv.Kind.Platforms = []string{"cpu", "cuda"}
	inv.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 8 << 30}}
	reports := map[string]contract.EnvironmentPreparation{}
	const tail = "Hash mismatch: private installer output"
	var staleFor string
	check := func(host string) contract.CheckinReply {
		t.Helper()
		req := contract.Checkin{Machine: host, Session: "session-" + host, Inventory: &inv, Prewarm: true, PrewarmReceipts: true, Ready: []string{"main-recipe"},
			Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{
				{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30},
				{Name: "cuda:0", CapacityBytes: 8 << 30, FreeBytes: 8 << 30},
			}}}
		if report, ok := reports[host]; ok {
			req.Environments = map[string]contract.EnvironmentPreparation{"locked-recipe": report}
			req.PreparationLog = &contract.PreparationLog{PrepareID: report.PrepareID, Tail: tail}
			if report.PrepareID == staleFor {
				req.PreparationLog.PrepareID = "stale"
			}
		}
		r, err := e.q.Checkin(e.ctx, req)
		if err != nil || find(r, contract.ActStart) != nil {
			t.Fatalf("background preparation got a device grant or failed check-in: %+v, %v", r, err)
		}
		return r
	}
	for _, host := range hosts {
		check(host)
	}
	s := spec("x")
	s.Class = "production"
	if err := e.q.SetReceiver(e.ctx, s.Project, "fixture", contract.Receiver{URL: "https://example.org/completion"}); err != nil {
		t.Fatal(err)
	}
	j, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s, NotifyTarget: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	e.tick()
	for _, host := range hosts {
		check(host)
	}
	selectBuild := func() (string, string) {
		t.Helper()
		e.tick()
		for _, host := range hosts {
			if r := check(host); r.PrepareID != "" {
				if r.PrepareKey != "locked-recipe" || reports[host].State == contract.EnvironmentFailed || !r.PrepareLogs {
					t.Fatalf("unexpected preparation on %s: %+v", host, r)
				}
				if want := contract.Share("production", "normal"); r.PrepareDiskWeight != want {
					t.Fatalf("preparing production on %s at disk weight %d, want %d", host, r.PrepareDiskWeight, want)
				}
				return host, r.PrepareID
			}
		}
		t.Fatal("no worker was asked to prewarm")
		return "", ""
	}
	const detail = contract.BuildDiagnosticHashMismatch
	reason := contract.BuildDiagnosticReason(detail)
	fail := func(host, id string, losses int) {
		t.Helper()
		retry := e.clock.Now().Add(time.Minute)
		elapsed := time.Duration(losses)*time.Second + 500*time.Millisecond
		reports[host] = contract.EnvironmentPreparation{
			State: contract.EnvironmentFailed, RetryAt: &retry, PrepareID: id, BuildElapsed: &elapsed,
			Cause: &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed, DetailCode: detail, Reason: reason},
		}
		check(host)
		// An unrelated withdrawal blocks stale offers but must preserve the
		// receipt's claimants until settlement.
		must(t, e.q.SetParity(e.ctx, contract.ParityApproval{Project: "other", Work: "extension:other", Kind: "cuda"}, true))
		e.tick() // the plan pass settles the report on the jobs waiting on that build
		if got := e.job(j.ID); got.Losses != losses {
			t.Fatalf("build on %s did not consume exactly one loss: %+v", host, got)
		}
	}
	first, request := selectBuild()
	if r := check(first); r.PrepareID != request {
		t.Fatalf("resending the request changed its receipt: %+v", r)
	}
	e.clock.Advance(time.Second) // so that the first job keeps its place
	quiet := spec("quiet")       // can only wait for the same build
	quiet.Class, quiet.Logs, quiet.AllowedMachines = "production", "none", []string{first}
	disabled := e.submit(quiet)
	// The receipt survives a queue restart. A standalone queue keeps no plan,
	// so the result counts against the jobs that the next plan finds waiting on the build.
	e.reopen()
	for _, host := range hosts {
		check(host)
	}
	e.tick()
	fail(first, request, 1)
	sibling := spec("later")
	sibling.AllowedMachines = []string{first}
	later := e.submit(sibling)
	e.reopen() // the same report must stay spent after another restart
	for _, host := range hosts {
		check(host)
	}
	if got := e.job(j.ID); got.Losses != 1 {
		t.Fatalf("replayed background failure charged a retry after restart: %+v", got)
	} else if c := got.ExecutionCause; c == nil || c.BuildSeconds == nil || *c.BuildSeconds != 1.5 {
		t.Fatalf("lost failed build time after restart: %+v", c)
	}
	for _, view := range e.snapshot().Jobs {
		if view.ID == j.ID && !slices.ContainsFunc(view.Refusals, func(r contract.Refusal) bool {
			return r.Kind == contract.RefusedSetup && r.Recipe == "locked-recipe"
		}) {
			t.Fatalf("failed sidecar recipe was lost after restart: %+v", view.Refusals)
		}
	}
	if got := e.job(later.ID); got.Losses != 0 {
		t.Fatalf("a later job inherited an unrelated failure: %+v", got)
	}
	if logs, err := e.q.Logs(e.ctx, later.ID, 0); err != nil || len(logs) != 0 {
		t.Fatalf("a later job inherited another receipt's output: %+v, %v", logs, err)
	}
	if logs, err := e.q.Logs(e.ctx, j.ID, 0); err != nil || len(logs) != 1 || logs[0].Attempt != 0 ||
		!strings.Contains(logs[0].Text, tail) || !strings.Contains(logs[0].Text, detail) || !strings.Contains(logs[0].Text, "1.5s") {
		t.Fatalf("expected one retained installer log after replay: %+v, %v", logs, err)
	}
	if got := e.job(disabled.ID); got.Losses != 1 {
		t.Fatalf("disabled job did not share the receipt: %+v", got)
	}
	if logs, err := e.q.Logs(e.ctx, disabled.ID, 0); err != nil || len(logs) != 0 {
		t.Fatalf("logged a disabled job on a shared receipt: %+v, %v", logs, err)
	}
	host, id := selectBuild()
	staleFor = id
	fail(host, id, 2)
	if logs, err := e.q.Logs(e.ctx, j.ID, 0); err != nil || len(logs) != 2 ||
		strings.Contains(logs[1].Text, tail) || !strings.Contains(logs[1].Text, detail) || !strings.Contains(logs[1].Text, "2.5s") {
		t.Fatalf("incorrect log receipt match: %+v, %v", logs, err)
	}
	host, id = selectBuild()
	fail(host, id, 3)
	e.tick()
	if got := e.job(j.ID); got.State != contract.StateQueued || got.DiagnosticCode != "" ||
		got.InfrastructureRetries != 3 || got.Losses != 3 || got.Attempt != 0 || got.ExecutionCause == nil ||
		got.ExecutionCause.DetailCode != detail || got.ExecutionCause.Reason != reason {
		t.Fatalf("unexpected cold build state: %+v", got)
	}
	history, err := e.q.Ledger(e.ctx, j.ID, 0, -1, 100)
	for _, entry := range history.Entries {
		if strings.Contains(entry.Reason, tail) {
			t.Fatal("installer output reached shared history")
		}
	}
	if err != nil || !slices.ContainsFunc(history.Entries, func(entry contract.LedgerEntry) bool {
		return entry.Attempt == 0 && entry.State == "queued" && strings.Contains(entry.Reason, detail+": "+reason) && strings.Contains(entry.Reason, "3.5s")
	}) {
		t.Fatalf("missing prewarm finding in attempt-0 history: %+v, %v", history, err)
	}
	selectBuild()
	if heads, _, err := e.q.CompletionHeads(e.ctx, e.clock.Now()); err != nil || len(heads) != 0 {
		t.Fatalf("reported a completion for a job still preparing: %+v, %v", heads, err)
	}
}

func TestEnvironmentCacheMissRetriesAfterPublication(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return []contract.Variant{{
			Target:   contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"},
			CPUCores: 1, Cards: 1, MinDeviceBytes: 1 << 30,
			Environment: &contract.EnvironmentRecipe{Key: "image", Backend: "uv"},
		}}, nil
	}
	e.reopen()
	inv := inventory
	inv.Kind.Platforms = []string{"cpu", "cuda"}
	inv.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 8 << 30}}
	check := func(ready []string, reports ...contract.AttemptReport) contract.CheckinReply {
		r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "worker", Session: "session",
			Inventory: &inv, Prewarm: true, Ready: ready, Attempts: reports,
			Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{
				{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30},
				{Name: "cuda:0", CapacityBytes: 8 << 30, FreeBytes: 8 << 30},
			}}})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	ready := []string{"image"}
	check(ready)
	s := spec("x")
	s.Class = "production"
	j := e.submit(s)
	e.tick()
	first := find(check(ready), contract.ActStart)
	if first == nil || !first.Launch.CacheOnly {
		t.Fatalf("missing initial cache-only grant: %+v", first)
	}
	check(nil, contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused,
		Cause: &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentNotReady,
			DetailCode: contract.EnvironmentCacheMiss, Reason: "the environment cache is no longer ready"}})
	e.tick()
	if r := check(nil); r.PrepareKey != "image" || find(r, contract.ActStart) != nil {
		t.Fatalf("lost cache should request preparation before a new launch: %+v", r)
	}
	e.clock.Advance(time.Second)
	check(ready)
	e.tick()
	if next := find(check(ready), contract.ActStart); next == nil || next.Ref.Job != j.ID {
		t.Fatalf("published cache did not reoffer job %s: %+v", j.ID, next)
	}
}

func TestPreviousWorkerCanStillPrewarmUnchangedRecipe(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return []contract.Variant{{
			Target:   contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"},
			CPUCores: 1, Cards: 1, MinDeviceBytes: 1 << 30,
			Environment: &contract.EnvironmentRecipe{Key: "unchanged", Backend: "uv"},
		}}, nil
	}
	e.reopen()
	inv := inventory
	inv.Kind.Platforms = []string{"cpu", "cuda"}
	inv.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 8 << 30}}
	check := func(ready ...string) contract.CheckinReply {
		t.Helper()
		r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "worker", Session: "session",
			Inventory: &inv, Prewarm: true, Ready: ready,
			Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{
				{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30},
				{Name: "cuda:0", CapacityBytes: 8 << 30, FreeBytes: 8 << 30},
			}}})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	check()
	s := spec("x")
	s.Class = "production"
	j := e.submit(s)
	e.tick()
	if r := check(); r.PrepareKey != "unchanged" || r.Recipe == nil || r.PrepareID != "" || find(r, contract.ActStart) != nil {
		t.Fatalf("previous worker did not receive a compatible preparation offer: %+v", r)
	}
	check("unchanged")
	e.tick()
	if st := find(check("unchanged"), contract.ActStart); st == nil || st.Ref.Job != j.ID {
		t.Fatalf("unchanged cache did not become startable on the previous worker: %+v", st)
	}
}

func TestBackgroundOwnerLockRejectionKeepsOutput(t *testing.T) {
	t.Parallel()
	cause := &contract.Cause{Operation: "environment", Class: "job", Code: "job_environment_invalid",
		Reason: "uv rejected the contents of uv.lock at line 4, column 11; regenerate the lock"}
	const output = "TOML parse error at line 4, column 11\n4 | package = true"
	testBackgroundFailureKeepsOutput(t, cause, output)
}

func TestBackgroundOpaqueInstallerExitWaitsAndKeepsOutput(t *testing.T) {
	t.Parallel()
	cause := &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed,
		DetailCode: contract.BuildDiagnosticInstaller, Reason: "the environment installer exited unsuccessfully (exit 1)"}
	testBackgroundFailureKeepsOutput(t, cause, "installer stderr")
}

func TestBackgroundUnsupportedPackagesFailTheJob(t *testing.T) {
	t.Parallel()
	cause := &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed,
		DetailCode: contract.BuildDiagnosticPlatform, Reason: contract.BuildDiagnosticReason(contract.BuildDiagnosticPlatform)}
	testBackgroundFailureKeepsOutput(t, cause, "no wheels with a matching platform tag")
}

func TestBackgroundUnsolvablePackagesFailEveryWaitingJob(t *testing.T) {
	t.Parallel()
	cause := &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed,
		DetailCode: contract.BuildDiagnosticUnsolvable, Reason: contract.BuildDiagnosticReason(contract.BuildDiagnosticUnsolvable)}
	testBackgroundFailureKeepsOutput(t, cause, "No solution found when resolving dependencies")
}

func testBackgroundFailureKeepsOutput(t *testing.T, cause *contract.Cause, output string) {
	t.Helper()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return []contract.Variant{{
			Target:   contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"},
			CPUCores: 1, Cards: 1, MinDeviceBytes: 1 << 30,
			Environment: &contract.EnvironmentRecipe{Key: "lock", Backend: "uv", LockFile: "uv.lock"},
		}}, nil
	}
	e.reopen()
	inv := inventory
	inv.Kind.Platforms = []string{"cpu", "cuda"}
	inv.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 8 << 30}}
	c := contract.Checkin{Machine: "worker", Session: "s", Inventory: &inv, Prewarm: true, PrewarmReceipts: true,
		Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{
			{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30},
			{Name: "cuda:0", CapacityBytes: 8 << 30, FreeBytes: 8 << 30},
		}}}
	check := func() contract.CheckinReply {
		t.Helper()
		reply, err := e.q.Checkin(e.ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	check()
	spec := spec("x")
	spec.Class = "production"
	j := e.submit(spec)
	var sharing contract.Job
	if cause.PackagesRefused() {
		sharing = e.submit(spec)
	}
	e.tick()
	build := check()
	if build.PrepareID == "" || !build.PrepareLogs {
		t.Fatalf("missing logged background preparation: %+v", build)
	}
	c.Environments = map[string]contract.EnvironmentPreparation{"lock": {
		State: contract.EnvironmentFailed, PrepareID: build.PrepareID, Cause: cause,
	}}
	c.PreparationLog = &contract.PreparationLog{PrepareID: build.PrepareID, Tail: output}
	check()
	e.tick()
	check() // replay after settlement
	e.tick()
	got := e.job(j.ID)
	if got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatalf("build finding spent a retry: %+v", got)
	}
	logs, err := e.q.Logs(e.ctx, j.ID, 0)
	if err != nil || len(logs) != 1 || !strings.HasSuffix(logs[0].Text, output+"\n") {
		t.Fatalf("expected the installer's output exactly once: %+v %v", logs, err)
	}
	if cause.Class == "job" {
		if got.State != contract.StateFailed || got.DiagnosticCode != "job_environment_invalid" ||
			!strings.Contains(got.Reason, "line 4, column 11") || logs[0].Text != output+"\n" {
			t.Fatalf("invalid lock did not fail as an owner error: %+v", got)
		}
		return
	}
	if cause.PackagesRefused() {
		for _, got := range []contract.Job{got, e.job(sharing.ID)} {
			if got.State != contract.StateFailed || got.DiagnosticCode != cause.DetailCode {
				t.Fatalf("job waited for packages its only machine can't install: %+v", got)
			}
		}
		return
	}
	if got.State != contract.StateQueued || got.Hold == nil || got.Hold.Code != contract.ReasonLaunchFailure ||
		!strings.Contains(got.Hold.Detail, "Last completed step: started the installer") {
		t.Fatalf("opaque installer exit did not name a repair hold: %+v", got)
	}
	e.reopen()
	e.clock.Advance(2 * time.Minute)
	c.Sample.At = e.clock.Now()
	check()
	e.tick()
	if reply := check(); reply.PrepareID != "" || reply.Recipe != nil {
		t.Fatalf("queue restart or elapsed time retried the same failed route: %+v", reply)
	}
	c.PreviousSession, c.Session = c.Session, "repaired"
	c.Environments, c.PreparationLog = nil, nil
	check()
	e.tick()
	if reply := check(); reply.PrepareID == "" || reply.PrepareID == build.PrepareID {
		t.Fatalf("the repaired worker did not receive a new preparation: %+v", reply)
	}
}

// A worker that replaces another, perhaps with older files, must say itself
// that it unpacks a source in parts.
func TestSourcePartsNeedAWorkerThatUnpacksThem(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	e.blobs.add(ref(1))
	e.blobs.add(ref(2))
	s := spec("true")
	s.PrepareSource, s.Files = true, contract.FileManifest{contract.SourceBundle: ref(1), contract.FirstSourcePart: ref(2)}
	complete := true
	starts := func(session, previous string, inv *contract.Inventory) bool {
		t.Helper()
		var started bool
		for range 2 {
			r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m", Session: session, PreviousSession: previous, Inventory: inv,
				Ledger: "original", LedgerComplete: complete,
				Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inventory.RAMBytes, FreeBytes: inventory.RAMBytes}}}})
			must(t, err)
			started = started || find(r, contract.ActStart) != nil
			e.tick()
		}
		return started
	}
	old, able := inventory, inventory
	able.SourceParts = true
	starts("able", "", &able)
	j := e.submit(s)
	if starts("replaced", "able", nil) || starts("replaced", "", &old) {
		t.Fatal("a worker that can't unpack parts was given some")
	}
	if !starts("updated", "replaced", &able) {
		t.Fatal("a worker that unpacks parts got none")
	}
	// Lose that start reply. An incomplete ledger proves nothing.
	ref := contract.AttemptRef{Job: j.ID, Attempt: 1}
	complete = false
	if starts("older", "updated", &old) || !custodyHeld(e, ref) {
		t.Fatal("replayed or released a start without its original ledger")
	}
	complete = true
	if starts("older", "", &old) || custodyHeld(e, ref) {
		t.Fatal("did not withdraw the missing start on the incapable worker")
	}
	if got := e.job(j.ID); got.State != contract.StateQueued || got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatalf("withdrawal charged the job: %s losses=%d retries=%d", got.State, got.Losses, got.InfrastructureRetries)
	}
	if !starts("restored", "older", &able) {
		t.Fatal("withdrawal did not leave the job runnable")
	}
}

func TestIsolatedModelLoadUsesWorkerDiskEvidence(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	e := newEnv(t)
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return []contract.Variant{{
			Target: contract.ExecutionTarget{Platform: "cpu"}, CPUCores: 1,
			Environment: &contract.EnvironmentRecipe{Key: "ordinary", ImageKey: "isolated", StagingEstimate: 6 * gib},
		}}, nil
	}
	e.reopen()
	inv := inventory
	inv.WheelImages, inv.IsolatedEnvironmentBuilds = true, "ready"
	c := contract.Checkin{Machine: "mac", Session: "session", Inventory: &inv,
		Sample: contract.Sample{At: e.clock.Now(), DiskAt: e.clock.Now(), FreeCPUs: 8,
			Disk: []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true,
				TotalBytes: 50 * gib, FreeBytes: 50 * gib, RoomBytes: 10 * gib, LentBytes: 10 * gib}}}}
	report := func() {
		t.Helper()
		if _, err := e.q.Checkin(e.ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	loadable := func() error {
		variants, _ := e.cfg.Variants(contract.Spec{}, nil)
		return e.q.checkLoadable(spec("model"), variants)
	}
	report()
	if err := loadable(); err == nil || !strings.Contains(err.Error(), "storage reservation too small") {
		t.Fatalf("cold image requires 12 GiB: %v", err)
	}
	c.Ready = []string{"isolated"}
	report()
	must(t, loadable())
	c.Ready = nil
	c.BuildStaging = map[string]uint64{"isolated": 4 * gib}
	report()
	must(t, loadable())
}

func TestIsolatedPreparationAdmissionUsesRecipeAndMeasuredDisk(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	for _, tc := range []struct {
		name     string
		estimate uint64
		targeted bool
	}{
		{name: "small"},
		{name: "large", estimate: 5 * gib},
		{name: "target-aware", estimate: 5 * gib, targeted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Planner = pour.New()
			e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
				target := contract.ExecutionTarget{OS: "darwin", Arch: "arm64"}
				r := &contract.EnvironmentRecipe{Key: "ordinary", ImageKey: "isolated", StagingEstimate: tc.estimate}
				if tc.targeted {
					r.TargetStaging = map[contract.ExecutionTarget]uint64{target: gib}
				}
				return []contract.Variant{{
					Target: contract.ExecutionTarget{Platform: "cpu"}, CPUCores: 1, Environment: r,
				}}, nil
			}
			e.reopen()
			inv := inventory
			inv.Kind.OS, inv.Kind.Arch = "darwin", "arm64"
			inv.WheelImages, inv.IsolatedEnvironmentBuilds = true, "ready"
			inv.TargetedIsolatedStaging = true
			req := contract.Checkin{Machine: "mac", Session: "session", Inventory: &inv, Prewarm: true,
				PrewarmReceipts: true, BuildStaging: map[string]uint64{},
				Sample: contract.Sample{FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 * gib}},
					Disk: []contract.DiskVolume{{ID: "root", TotalBytes: 256 * gib, FreeBytes: 48 * gib, RoomBytes: 8 * gib, LentBytes: 216 * gib}}}}
			check := func() contract.CheckinReply {
				t.Helper()
				req.Sample.At = e.clock.Now()
				r, err := e.q.Checkin(e.ctx, req)
				if err != nil || find(r, contract.ActStart) != nil {
					t.Fatalf("expected background preparation, got %+v, %v", r, err)
				}
				return r
			}
			check()
			s := spec("x")
			s.WorkerData = contract.WorkerDataEphemeral
			j := e.submit(s)
			e.tick()
			reply := check()
			if tc.estimate == 0 || tc.targeted {
				if reply.PrepareID == "" || reply.PrepareKey != "isolated" {
					t.Fatalf("small recipe did not get a build receipt with 8 GiB above the floor: %+v", reply)
				}
				if tc.targeted && (reply.Recipe == nil || reply.Recipe.StagingEstimate != gib) {
					t.Fatalf("preparation did not carry the worker's cold estimate: %+v", reply.Recipe)
				}
				elapsed := 3500 * time.Millisecond
				req.BuildStaging = map[string]uint64{"isolated": 5 * gib}
				req.Environments = map[string]contract.EnvironmentPreparation{"isolated": {
					State: contract.EnvironmentFailed, PrepareID: reply.PrepareID, BuildElapsed: &elapsed,
					Cause: &contract.Cause{Operation: "environment", Class: contract.BuildReservationGrew,
						Reason: contract.BuildDiagnosticReason(contract.BuildDiagnosticDiskLimit),
						Code:   contract.CauseEnvironmentBuildFailed, DetailCode: contract.BuildDiagnosticDiskLimit},
				}}
				check()
				e.tick()
				reply = check()
				got := e.job(j.ID)
				cause := got.ExecutionCause
				if !cause.BuildDiskReservationGrew() || cause.BuildSeconds == nil || *cause.BuildSeconds != elapsed.Seconds() ||
					got.Attempt != 0 || got.InfrastructureRetries != 0 {
					t.Fatalf("lost reservation correction or charged a retry: %+v", got)
				}
				history, err := e.q.Ledger(e.ctx, j.ID, 0, -1, 100)
				must(t, err)
				if !slices.ContainsFunc(history.Entries, func(entry contract.LedgerEntry) bool {
					return entry.Attempt == 0 && strings.Contains(entry.Reason, cause.DetailCode) && strings.Contains(entry.Reason, "3.5s")
				}) {
					t.Fatalf("missing disk correction in history: %+v", history.Entries)
				}
			}
			if reply.PrepareID != "" || reply.DiskNeed["root"] != 10*gib {
				t.Fatalf("large reservation should wait for disk: %+v", reply)
			}
			got := e.job(j.ID)
			want := fmt.Sprintf("waiting for disk headroom (%d bytes needed, %d bytes of room in the storage reservation)", 10*gib, 8*gib)
			if got.Losses != 0 || got.EnvironmentPreparation == nil || got.EnvironmentPreparation.Detail != want {
				t.Fatalf("expected byte counts and no infrastructure loss, got %+v", got)
			}
			req.Sample.Disk = slices.Clone(req.Sample.Disk)
			req.Sample.Disk[0].RoomBytes = 10 * gib
			check()
			e.tick()
			if r := check(); r.PrepareID == "" || r.PrepareKey != "isolated" {
				t.Fatalf("build did not get an offer once its reservation fit: %+v", r)
			}
		})
	}
}

func TestCancelWakesOnceAndIsNotAHostFault(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("x"))
	r := e.start("m1", "s1")
	woken := watchHints(t, e.q, contract.Checkin{Machine: "m1", Session: "s1"})
	e.checkin("m1", "s1", running(r))
	e.tick()
	woken(0) // reports and quiet passes order nothing
	if _, err := e.q.Cancel(e.ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	woken(1)
	e.checkin("m1", "s1", running(r))
	e.tick()
	woken(0) // the same order is not news twice
	e.checkin("m1", "s1", contract.AttemptReport{Ref: r, Phase: contract.PhaseReleased, Started: true, StartedAt: &t0})
	if obs := e.lastObs(); obs.Outcome != contract.OutcomeCancelled {
		t.Fatalf("cancelled end recorded as %s", obs.Outcome)
	}
}

// cancelledAtLock models a request that reaches the queue, then expires
// before the writer can reconcile it.
type cancelledAtLock struct {
	context.Context
	checked bool
}

func (c *cancelledAtLock) Err() error {
	if c.checked {
		return context.Canceled
	}
	c.checked = true
	return nil
}

func TestCancelledCheckinProtectsOnlyItsArrivalWindow(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, session, previous string
		protects                bool
	}{
		{name: "bound", session: "s1", protects: true},
		{name: "successor", session: "s2", previous: "s1", protects: true},
		{name: "unrelated", session: "s2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			j := e.submit(spec("x"))
			ref := e.start("m1", "s1")
			e.checkin("m1", "s1", running(ref))
			m := e.q.machines["m1"]
			lastSeen, allowance := m.lastSeen, machineLossGrace
			e.clock.Advance(allowance - time.Second)
			arrival := e.clock.Now()
			c := contract.Checkin{Machine: "m1", Session: tc.session, PreviousSession: tc.previous, Attempts: []contract.AttemptReport{running(ref)}}
			if _, err := e.q.Checkin(&cancelledAtLock{Context: e.ctx}, c); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled check-in returned %v", err)
			}
			if !m.lastSeen.Equal(lastSeen) || m.rec.Session != "s1" {
				t.Fatal("cancelled check-in changed the accepted report or custody")
			}
			e.clock.Advance(2 * time.Second)
			e.tick()
			if m.lost == tc.protects {
				t.Fatalf("silent=%v at the accepted report's deadline, protects=%v", m.lost, tc.protects)
			}
			e.clock.Advance(arrival.Add(allowance).Sub(e.clock.Now()) + time.Second)
			e.tick()
			if got := e.job(j.ID); !m.lost || got.State != contract.StateQueued || got.Attempt != ref.Attempt || got.Losses != 0 {
				t.Fatalf("contact expiry changed custody: silent=%v state=%s attempt=%d losses=%d", m.lost, got.State, got.Attempt, got.Losses)
			}
		})
	}
}

func TestSubmitValidationCodes(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	zero := 0
	for name, c := range map[string]struct {
		mut  func(*contract.Spec)
		code string
	}{
		"checkpoint": {func(s *contract.Spec) { s.Resumable = true }, contract.CodeCheckpointPolicy},
		"resume": {func(s *contract.Spec) {
			s.Resumable, s.CheckpointPolicy = true, "local_files"
			s.ResumeCompatibility = &contract.ResumeCompatibility{Targets: []contract.ResumeTarget{{Target: contract.ExecutionTarget{Platform: "cpu"}}}}
		}, contract.CodeCheckpointPolicy},
		"worker_data":          {func(s *contract.Spec) { s.Advanced = &contract.Advanced{WorkerData: "keep"} }, "job_worker_data_unsupported"},
		"platform":             {func(s *contract.Spec) { s.Needs.Platform.Required = []string{"tpu"} }, "job_platform_invalid"},
		"pin":                  {func(s *contract.Spec) { s.Advanced = &contract.Advanced{Pin: &contract.Pin{Host: "h"}} }, "job_placement_invalid"},
		"empty run executable": {func(s *contract.Spec) { s.Run.Command = []string{""} }, "job_execution_invalid"},
		"empty execution executable": {func(s *contract.Spec) {
			s.Run.Command = nil
			s.Execution = &contract.ExecutionSpec{}
			s.Execution.Main.Command = []string{""}
		}, "job_execution_invalid"},
		"empty execution overrides run": {func(s *contract.Spec) {
			s.Execution = &contract.ExecutionSpec{}
		}, "job_execution_invalid"},
		"execution": {func(s *contract.Spec) { s.Run.Command = nil }, "job_execution_invalid"},
		"gpu_count": {func(s *contract.Spec) { s.Needs.GPU = &contract.GPUSelection{Count: &zero} }, "gpu_selector_invalid"},
		"key":       {func(s *contract.Spec) { s.SubmissionKey = "bad key" }, contract.CodeSubmissionInvalid},
		"file":      {func(s *contract.Spec) { s.Files = contract.FileManifest{"x": ref(9)} }, contract.CodeArtifactUnknown},
	} {
		s := spec("x")
		c.mut(&s)
		if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s}); code(err) != c.code {
			t.Errorf("%s: got %v, want %s", name, err, c.code)
		}
	}
	s := spec("x")
	const pinReason = "reproduce a test failure on this machine"
	s.Advanced = &contract.Advanced{Pin: &contract.Pin{Host: "m1", Reason: pinReason}}
	j := e.submit(s)
	if len(j.Spec.AllowedMachines) != 1 || j.Spec.RequirementReasons["host"] != pinReason || j.Spec.Advanced != nil {
		t.Fatalf("pin not folded: %+v", j.Spec)
	}
}

// r6.77's diagnostics.reports is accepted and kept as keep_on_failure with
// its format. A keyed repeat is answered by the spec as submitted, the form
// r6.77 fingerprinted, before the fold.
func TestDiagnosticsReportsFoldIntoKeepOnFailure(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("pytest")
	s.SubmissionKey = "tests-1"
	s.KeepOnFailure = []contract.KeepFile{{Path: "log.txt"}}
	s.Diagnostics = &contract.Diagnostics{Reports: []contract.KeepFile{{Path: "junit.xml", Format: "pytest-junit"}, {Path: "log.txt", Format: "pytest-junit"}}}
	j := e.submit(s)
	want := []contract.KeepFile{{Path: "log.txt"}, {Path: "junit.xml", Format: "pytest-junit"}}
	if got := e.stored(j.ID).Spec; got.Diagnostics != nil || !slices.Equal(got.KeepOnFailure, want) {
		t.Fatalf("stored keep_on_failure %+v, diagnostics %+v", got.KeepOnFailure, got.Diagnostics)
	}
	if again := e.submit(s); again.ID != j.ID {
		t.Fatalf("keyed repeat made %s, want %s", again.ID, j.ID)
	}
}

func TestCondemnedFileRefusesRacingSubmit(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.blobs.add(ref(5))
	e.blobs.add(ref(6))
	// A live job's stored shared input is held however old (the import dry
	// run found retention deleting these for unfinished jobs).
	shared := spec("y")
	shared.SharedInputs = map[string]contract.SharedInput{"corpus": {SHA256: ref(6).SHA256, SizeBytes: 6}}
	e.submit(shared)
	s := spec("x")
	s.Files = contract.FileManifest{"in": ref(5)}
	j := e.submit(s)
	e.q.Cancel(e.ctx, j.ID)
	e.clock.Advance(73 * time.Hour)
	condemned, err := e.q.CondemnFiles(e.ctx, e.clock.Now().Add(-72*time.Hour))
	if err != nil || len(condemned) != 1 || condemned[0] != ref(5) {
		t.Fatalf("%v %v", condemned, err)
	}
	if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s}); code(err) != "file_store_busy" {
		t.Fatalf("racing submit: %v", err)
	}
	e.q.CondemnFiles(e.ctx, time.Time{}) // bytes removed; the window ends
	if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s}); err != nil {
		t.Fatalf("re-uploaded file refused: %v", err)
	}
	live, _ := e.q.CondemnFiles(e.ctx, e.clock.Now().Add(time.Hour))
	if len(live) != 0 {
		t.Fatal("a live job's input was condemned")
	}
}

// A result or checkpoint naming bytes stored long ago (an upload the store
// deduplicated) races the sweep: condemnation lands while the queue checks
// the bytes outside its lock. The commit refuses it as retryable instead of
// accepting files the sweep then removes; sent again, it is accepted.
func TestCondemnedFileRefusesRacingResultAndCheckpoint(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("x")
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	e.submit(s)
	r := e.start("m1", "s1")
	stored := func(refs ...contract.FileRef) {
		for _, f := range refs {
			e.blobs.add(f)
			e.q.FileStored(e.ctx, f)
		}
	}
	// race runs write with condemnation landing during its byte check.
	race := func(condemn bool, write func() error) error {
		block, entered := make(chan struct{}), make(chan struct{})
		e.blobs.mu.Lock()
		e.blobs.block, e.blobs.statEntered = block, entered
		e.blobs.mu.Unlock()
		done := make(chan error, 1)
		go func() { done <- write() }()
		select {
		case <-entered:
		case err := <-done:
			close(block)
			t.Fatalf("write returned before Stat: %v", err)
		}
		e.blobs.mu.Lock()
		e.blobs.block = nil
		e.blobs.mu.Unlock()
		if condemn {
			if got, err := e.q.CondemnFiles(e.ctx, e.clock.Now().Add(-72*time.Hour)); err != nil || len(got) == 0 {
				t.Fatalf("condemned %v %v", got, err)
			}
		}
		close(block)
		return <-done
	}
	var ack contract.CheckpointAck
	save := func() error {
		var err error
		ack, err = e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: r, Machine: "m1", Session: "s1", Marker: ref(9),
			Checkpoint: contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/w": ref(8)}}})
		return err
	}
	result := func() error {
		return e.complete("m1", "s1", r, true, contract.OutcomeAccepted, contract.FileManifest{"out": ref(7)})
	}

	stored(ref(8), ref(9))
	e.clock.Advance(73 * time.Hour)
	if err := race(true, save); code(err) != contract.CodeFileStoreBusy || e.stored(r.Job).Checkpoint != nil {
		t.Fatalf("racing checkpoint: %v", err)
	}
	_, err := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: r, Machine: "m1", Session: "s1",
		Checkpoint: contract.FileCheckpoint{Generation: 1}, Sending: []contract.FileRef{ref(8)}})
	if code(err) != contract.CodeFileStoreBusy {
		t.Fatalf("upload started during removal: %v", err)
	}
	e.q.CondemnFiles(e.ctx, time.Time{}) // bytes removed; the worker uploads them again
	stored(ref(8), ref(9))
	if err := race(false, save); err != nil || !ack.Accepted || ack.Generation != 1 {
		t.Fatalf("checkpoint sent again: %+v, %v", ack, err)
	}

	stored(ref(7))
	e.clock.Advance(73 * time.Hour)
	if err := race(true, result); code(err) != contract.CodeFileStoreBusy || e.job(r.Job).State.Terminal() {
		t.Fatalf("racing result: %v", err)
	}
	e.q.CondemnFiles(e.ctx, time.Time{})
	stored(ref(7))
	if err := race(false, result); err != nil || e.job(r.Job).State != contract.StateSucceeded {
		t.Fatalf("result sent again: %v", err)
	}
}

// A sweep can run to its end between a worker's upload and its report:
// the bytes are gone and the condemnation over before the report captures
// the fence. The worker still has the files, so the report is refused as
// retryable (it uploads them again) and never for good. A report naming
// bytes the store never had stays refused for good. A reuse of stored
// bytes that races the condemnation is refused the same way, and once the
// removal ends it finds nothing stored and the sender uploads.
func TestSweptFilesInAWorkerReportAreUploadedAgain(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("x")
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	e.submit(s)
	r := e.start("m1", "s1")
	sweep := func(refs ...contract.FileRef) {
		for _, f := range refs {
			e.blobs.add(f)
			e.q.FileStored(e.ctx, f)
		}
		e.clock.Advance(73 * time.Hour)
		if got, _ := e.q.CondemnFiles(e.ctx, e.clock.Now().Add(-72*time.Hour)); len(got) != len(refs) {
			t.Fatalf("condemned %v", got)
		}
		// A sender reusing the bytes now is told to come back.
		if ok, err := e.q.FileReused(e.ctx, refs[0]); ok || code(err) != contract.CodeFileStoreBusy {
			t.Fatalf("reuse during the removal: %v %v", ok, err)
		}
		e.blobs.expire(refs...)
		e.q.CondemnFiles(e.ctx, time.Time{})
		if ok, err := e.q.FileReused(e.ctx, refs[0]); ok || err != nil {
			t.Fatalf("reuse after the removal: %v %v", ok, err)
		}
	}
	save := func() (contract.CheckpointAck, error) {
		return e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: r, Machine: "m1", Session: "s1", Marker: ref(9),
			Checkpoint: contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/w": ref(8)}}})
	}
	sweep(ref(8), ref(9))
	if _, err := save(); code(err) != contract.CodeFileStoreBusy {
		t.Fatalf("checkpoint after its files were swept: %v", err)
	}
	e.blobs.add(ref(8), ref(9))
	if ack, err := save(); err != nil || !ack.Accepted || ack.Generation != 1 {
		t.Fatalf("checkpoint uploaded again: %+v, %v", ack, err)
	}
	result := func() error {
		return e.complete("m1", "s1", r, true, contract.OutcomeAccepted, contract.FileManifest{"out": ref(7)})
	}
	if err := result(); code(err) != contract.CodeArtifactUnknown {
		t.Fatalf("result naming bytes never stored: %v", err)
	}
	sweep(ref(7))
	if err := result(); code(err) != contract.CodeFileStoreBusy || e.job(r.Job).State.Terminal() {
		t.Fatalf("result after its output was swept: %v", err)
	}
	e.blobs.add(ref(7))
	if err := result(); err != nil || e.job(r.Job).State != contract.StateSucceeded {
		t.Fatalf("result uploaded again: %v", err)
	}
}

func TestWaitDistinguishesUnavailableAndInvalidRows(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	opts := api.Options{Token: "fixture"}
	old := api.Handler(e.q, e.blobs, opts)
	e.reopen()
	if err := e.q.write(func(tx *store.Tx) error {
		return tx.Put(store.Jobs, "bad", "invalid job row", "p", 0, 0)
	}); err != nil {
		t.Fatal(err)
	}
	current := api.Handler(e.q, e.blobs, opts)
	for _, tc := range []struct {
		handler http.Handler
		body    string
		status  int
		code    string
	}{
		{old, `{"ids":["job"],"seconds":25}`, 503, "status_unavailable"}, // closed subscription
		{old, `{"ids":["job"]}`, 503, "status_unavailable"},              // closed read pool
		{current, `{"ids":["bad"],"seconds":25}`, 500, "request_failed"},
		{current, `{"ids":["missing"]}`, 404, contract.CodeJobUnknown},
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/wait", strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer fixture")
		reply := httptest.NewRecorder()
		tc.handler.ServeHTTP(reply, req)
		if reply.Code != tc.status || reply.Header().Get("X-Myce-Error-Code") != tc.code {
			t.Errorf("wait %s: got %d %s, want %d %s", tc.body, reply.Code, reply.Body, tc.status, tc.code)
		}
	}
}

func TestWaitWakesOnRevision(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		j := e.submit(spec("x"))
		r := contract.WaitRequest{IDs: []string{j.ID}, After: map[string]uint64{j.ID: e.job(j.ID).Revision}, Seconds: 60}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var reply contract.WaitReply
		var waitErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			reply, waitErr = e.q.Wait(ctx, r)
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatalf("wait returned before the revision changed: %+v, %v", reply, waitErr)
		default:
		}
		if _, err := e.q.Cancel(e.ctx, j.ID); err != nil {
			t.Fatal(err)
		}
		<-done
		if waitErr != nil || len(reply.Jobs) != 1 || reply.Jobs[0].State != contract.StateCancelled {
			t.Fatalf("wait did not wake on cancellation: %+v, %v", reply, waitErr)
		}
	})
}

// A reader that falls more than its buffers behind keeps its stream and
// receives every commit, in order, from the change log, then live ones.
func TestSlowEventReaderCatchesUpWithoutGaps(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	first := e.submit(spec("committed before subscription"))
	ch, err := e.q.Events(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{first.ID}
	for range 1200 { // more job commits than the live and out buffers hold, while nobody reads
		want = append(want, e.submit(spec("x")).ID)
	}
	next := func() contract.Event {
		t.Helper()
		select {
		case ev, ok := <-ch.Events:
			if !ok {
				t.Fatal("stream closed after falling behind")
			}
			return ev
		case <-time.After(5 * time.Second):
			t.Fatal("no event")
		}
		return contract.Event{}
	}
	if ev := next(); ev.Kind != "job" || ev.Job != first.ID || ev.Seq == 0 {
		t.Fatalf("initial replay: %+v", ev)
	}
	got := []string{first.ID}
	seen := map[string]bool{first.ID: true}
	for last := uint64(0); len(got) < len(want); {
		ev := next()
		if ev.Seq < last {
			t.Fatalf("out of order: %d after %d", ev.Seq, last)
		}
		last = ev.Seq
		if ev.Kind == "job" && !seen[ev.Job] {
			seen[ev.Job] = true
			got = append(got, ev.Job)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatal("job events skipped or reordered")
	}
	e.q.Cancel(e.ctx, want[0])
	for ev := next(); ev.Job != want[0] || ev.State != contract.StateCancelled; ev = next() {
	}
}

func TestPolicyRevisionAndLedger(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	doc := []byte("version: 1\ntiers:\n  - name: all\n    selectors: [\"*/*\"]\nprojects:\n  p: {weight: 2, max_concurrent: 3}\n")
	if _, err := e.q.SetPolicy(e.ctx, doc, 5); code(err) != contract.CodePolicyRevision {
		t.Fatalf("stale revision: %v", err)
	}
	p, err := e.q.SetPolicy(e.ctx, doc, 0)
	if err != nil || p.Revision != 1 {
		t.Fatalf("%+v %v", p, err)
	}
	if _, err := e.q.SetPolicy(e.ctx, []byte("version: 1\ntiers: []\nbogus: 1\n"), 1); err == nil {
		t.Fatal("unknown field accepted")
	}
	hold := "version: 1\nextension_device_holds:\n  - {machine: m, identity: card, digest: "
	if _, err := e.q.SetPolicy(e.ctx, []byte(hold+"partial}"), 1); err == nil {
		t.Fatal("partial digest accepted")
	}
	digest := strings.Repeat("a", 64)
	if _, err := e.q.SetPolicy(e.ctx, []byte(hold+digest+"}"), 1); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	current, _, err := e.q.Policy(e.ctx)
	if err != nil || !current.DeviceHeld("m", contract.Device{Identity: "card"}, &contract.JobView{}, &contract.Variant{Extension: digest}) {
		t.Fatalf("lost hold on restart: %+v %v", current, err)
	}
	if _, err := e.q.SetPolicy(e.ctx, doc, current.Revision); err != nil {
		t.Fatal(err)
	}
	j := e.submit(spec("x"))
	e.q.Cancel(e.ctx, j.ID)
	page, err := e.q.Ledger(e.ctx, j.ID, 0, -1, 10)
	if err != nil || len(page.Entries) < 2 || page.Entries[len(page.Entries)-1].State != string(contract.StateCancelled) {
		t.Fatalf("%+v %v", page, err)
	}
	if err := e.q.SetSetting(e.ctx, "release", []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	if v, _ := e.q.Setting(e.ctx, "release"); string(v) != `{"v":1}` {
		t.Fatalf("setting %s", v)
	}
}

func TestAgentHostOnOlderWorker(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	// A worker from before the shared profile never sends SupportsSharedHost.
	check := func(reports ...contract.AttemptReport) contract.CheckinReply {
		c := workerReport()
		c.Machine, c.Session, c.SupportsSharedHost, c.Attempts = "m1", "s1", false, reports
		c.Sample.At = e.clock.Now()
		reply, err := e.q.Checkin(e.ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	check()
	set := func(action string, want bool) {
		st, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Action: action})
		if err != nil || st.AgentHost != want || st.InteractiveReserveGB != 0 || st.Off != "" {
			t.Fatalf("%s: %+v %v", action, st, err)
		}
	}
	set("agents", true)
	e.cfg.Planner = pour.New()
	e.reopen()
	check()
	j := e.submit(spec("ordinary"))
	e.tick()
	d := find(check(), contract.ActStart)
	if d == nil || d.Launch.InteractiveReserveGB != 0 {
		t.Fatalf("expected ordinary launch: %+v", d)
	}
	check(running(d.Ref))
	set("clear_agents", false)
	got, err := e.q.Job(e.ctx, j.ID)
	if err != nil || got.State != contract.StateRunning || !strings.Contains(got.Reason, "agent host") {
		t.Fatalf("lost grant explanation: %q %s %v", got.Reason, got.State, err)
	}
}

func TestHostProfileMaintenance(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.checkin("m1", "s1")
	set := contract.HostOff{Machine: "m1", Action: "profile", InteractiveReserveGB: 8}
	if _, err := e.q.SetHostOff(e.ctx, set); code(err) != "host_not_drained" {
		t.Fatalf("changed a live host: %v", err)
	}
	if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true}); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*contract.HostOff){
		func(r *contract.HostOff) { r.Action = "" },
		func(r *contract.HostOff) { r.Action = "clear_profile" },
		func(r *contract.HostOff) { r.Device = "card" },
		func(r *contract.HostOff) { r.Stop = true },
		func(r *contract.HostOff) { r.InteractiveReserveGB = 0 },
		func(r *contract.HostOff) { r.InteractiveReserveGB = 33 },
	} {
		bad := set
		change(&bad)
		if _, err := e.q.SetHostOff(e.ctx, bad); code(err) != "host_control_invalid" {
			t.Fatalf("accepted %+v: %v", bad, err)
		}
	}
	st, err := e.q.SetHostOff(e.ctx, set)
	if err != nil || st.Off == "" || st.InteractiveReserveGB != set.InteractiveReserveGB {
		t.Fatalf("profile %+v: %v", st, err)
	}
	e.reopen()
	e.checkin("m1", "s1")
	st, err = e.q.HostState(e.ctx, "m1")
	if err != nil || st.Off == "" || st.InteractiveReserveGB != set.InteractiveReserveGB {
		t.Fatalf("lost profile after restart: %+v %v", st, err)
	}
	st, err = e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Action: "clear_profile"})
	if err != nil || st.Off == "" || st.InteractiveReserveGB != 0 {
		t.Fatalf("clear profile %+v: %v", st, err)
	}
}

func TestHostProfileInstalledSlice(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	inv := inventory
	inv.Role, inv.SliceGB, inv.SliceCores = "interactive", 4, 2
	req := contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, SupportsSharedHost: true,
		Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{
			{Name: "ram", CapacityBytes: inv.RAMBytes, SliceBytes: 4 << 30, FreeBytes: 24 << 30, ReserveBytes: 4 << 30},
		}}}
	check := func() {
		t.Helper()
		c := req
		c.Sample.Pools = slices.Clone(req.Sample.Pools)
		if _, err := e.q.Checkin(e.ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	check()
	if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true}); err != nil {
		t.Fatal(err)
	}
	set := contract.HostOff{Machine: "m1", Action: "profile", InteractiveReserveGB: 12}
	if _, err := e.q.SetHostOff(e.ctx, set); err != nil {
		t.Fatal(err)
	}
	e.q.mu.Lock()
	mv := e.q.machineView(e.q.machines["m1"], e.clock.Now(), nil)
	e.q.mu.Unlock()
	ram := mv.Sample.Pools[0]
	if mv.Inventory.SliceCores != 2 || ram.CapacityBytes != inv.RAMBytes || ram.AdmissionReserve() != 12<<30 || ram.Ceiling() != 4<<30 {
		t.Fatalf("got %+v, cores %v", ram, mv.Inventory.SliceCores)
	}
}

// A refused private attempt has no result to keep: its release lets the
// worker delete what it staged, and the queue records the receipt.
func TestPrivateGrantLostRefusalReply(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("refusal"))
	e.checkin("m1", "s")
	e.tick()
	d := find(e.checkin("m1", "s"), contract.ActStart)
	if d == nil {
		t.Fatal("missing grant")
	}
	r := contract.AttemptReport{Ref: d.Ref, PrivateData: true, Phase: contract.PhaseRefused}
	e.checkin("m1", "s", r) // release reply lost before the worker wrote its journal
	for _, phase := range []contract.AttemptPhase{contract.PhaseRefused, contract.PhaseStaging, contract.PhaseExited} {
		r.Phase = phase
		release := find(e.checkin("m1", "s", r), contract.ActRelease)
		if release == nil || release.ResultAbandoned || !release.ResultAccepted {
			t.Fatalf("unresolved %s: %+v", phase, release)
		}
	}
	if reply := e.checkin("other", "s", r); len(reply.Stale) != 1 || find(reply, contract.ActRelease) != nil {
		t.Fatal("another worker was authorized to discard a result")
	}
	r.Phase, r.Deletion = contract.PhaseReleased, &contract.DeletionReceipt{Machine: "m1", Verified: true, At: time.Now(),
		Removed: []string{"attempt_tree", "custody_payload"}}
	if reply := e.checkin("m1", "s", r); !slices.Contains(reply.DeletionAcks, d.Ref) {
		t.Fatalf("deletion receipt not acknowledged: %+v", reply)
	}
	if got := e.job(j.ID).WorkerDataDeletions[d.Ref.Attempt]; !got.Verified {
		t.Fatalf("job shows no deletion receipt: %+v", e.job(j.ID).WorkerDataDeletions)
	}
}

func TestAttemptDiskManifestCopies(t *testing.T) {
	t.Parallel()
	j := &store.Job{
		Spec: contract.Spec{
			Files: contract.FileManifest{contract.SourceBundle: {SizeBytes: 3}, "input": {SizeBytes: 5}},
			SharedInputs: map[string]contract.SharedInput{
				"archive": {SizeBytes: 7, UnpackedBytes: 11},
				"tree":    {Manifest: contract.FileManifest{"entry": {SizeBytes: 13}}},
			},
		},
		Dependency: &contract.DependencyState{Files: contract.FileManifest{"output": {SizeBytes: 17}}},
		Checkpoint: &store.Checkpoint{Files: contract.FileManifest{"ckpt": {SizeBytes: 19}}},
	}
	if got := attemptDisk(j).InputBytes; got != 2*(3+5+17)+7+11+13+19 {
		t.Fatalf("staged bytes = %d", got)
	}
	j.Spec.Disk = &contract.DiskNeeds{InputBytes: 100}
	if got := attemptDisk(j).InputBytes; got != 119 {
		t.Fatalf("declared input and checkpoint = %d", got)
	}
	j.Spec.Files["large"] = contract.FileRef{SizeBytes: 1<<63 - 1}
	if got := attemptDisk(j).InputBytes; got != ^uint64(0) {
		t.Fatalf("disk charge wrapped to %d", got)
	}
}

func TestHostProfilePreparation(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return []contract.Variant{{
			Target: contract.ExecutionTarget{Platform: "cpu"}, CPUCores: 1,
			Environment: &contract.EnvironmentRecipe{Key: "ordinary", ImageKey: "isolated", StagingEstimate: 5 << 30,
				TargetStaging: map[contract.ExecutionTarget]uint64{{OS: "darwin", Arch: "arm64"}: 2 << 30}},
		}}, nil
	}
	e.reopen()
	inv := inventory
	inv.Kind.OS, inv.Kind.Arch = "darwin", "arm64"
	inv.WheelImages, inv.IsolatedEnvironmentBuilds = true, "ready"
	inv.TargetedIsolatedStaging = true
	req := contract.Checkin{Machine: "mac", Session: "s", Inventory: &inv, Prewarm: true, PrewarmReceipts: true, SupportsSharedHost: true,
		Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{
			{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30},
		}}}
	check := func() contract.CheckinReply {
		t.Helper()
		c := req
		c.Sample.Pools = slices.Clone(req.Sample.Pools)
		c.Sample.Disk, c.Environments = slices.Clone(req.Sample.Disk), maps.Clone(req.Environments)
		r, err := e.q.Checkin(e.ctx, c)
		if err != nil || r.Recipe != nil || r.PrepareKey != "" {
			t.Fatalf("check-in: %+v %v", r, err)
		}
		return r
	}
	check()
	off := contract.HostOff{Machine: "mac", Off: true}
	set := contract.HostOff{Machine: "mac", Action: "profile", InteractiveReserveGB: 12}
	for _, r := range []contract.HostOff{off, set, {Machine: "mac"}} {
		if _, err := e.q.SetHostOff(e.ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	// A shared profile replaces prewarm with an in-grant build even
	// when this worker still advertises the previous ready image.
	req.Ready = []string{"isolated"}
	req.Cached = []string{"old"}
	req.Sample.Disk = []contract.DiskVolume{{ID: "root", TotalBytes: 64 << 30, FreeBytes: 44 << 30, RoomBytes: 4 << 30, LentBytes: 24 << 30}}
	check()
	s := spec("x")
	s.Class = "production"
	job := e.submit(s)
	e.tick()
	req.SupportsSharedHost = false
	if r := check(); find(r, contract.ActStart) != nil {
		t.Fatal("sent a shared grant to an unsupported worker")
	}
	req.SupportsSharedHost = true
	req.Sample.Pools[0].FreeBytes = 12 << 30
	if r := check(); find(r, contract.ActStart) != nil {
		t.Fatal("ignored owner burst after planning")
	}
	req.Sample.Pools[0].FreeBytes = 30 << 30
	e.tick()
	req.Sample.Disk[0].RoomBytes--
	if r := check(); find(r, contract.ActStart) != nil {
		t.Fatal("cold build no longer fit at delivery")
	}
	req.Sample.Disk[0].RoomBytes++
	check()
	e.tick()
	r := check()
	d := find(r, contract.ActStart)
	if !r.NoRetainedData || d == nil || !d.Launch.NoRetainedData || d.Launch.WorkerData != contract.WorkerDataEphemeral ||
		d.Launch.CacheOnly || d.Launch.RetainEnvironment || d.Launch.Variant.MinScratch != 4<<30 || !d.Launch.Variant.UsesIsolatedImages() ||
		d.Launch.Variant.Environment.StagingEstimate != 2<<30 {
		t.Fatalf("wanted a private, on-demand build: %+v", r)
	}
	// The installer learned a larger staging requirement on this grant.
	// Replan with that measurement without spending an infrastructure retry.
	req.BuildStaging = map[string]uint64{"isolated": 3 << 30}
	req.Attempts = []contract.AttemptReport{{Ref: d.Ref, PrivateData: true, Phase: contract.PhaseRefused,
		Cause: &contract.Cause{Operation: "environment", Code: contract.CauseEnvironmentBuildFailed,
			DetailCode: contract.BuildDiagnosticDiskLimit, Class: contract.BuildReservationGrew}}}
	check()
	req.Attempts = nil
	e.tick()
	if got := e.job(job.ID); got.Losses != 0 || got.InfrastructureRetries != 0 || got.State != contract.StateQueued {
		t.Fatalf("reservation growth charged %d losses and %d retries, state %s", got.Losses, got.InfrastructureRetries, got.State)
	}
	if r := check(); find(r, contract.ActStart) != nil || r.ProductionDisk["root"] != 6<<30 {
		t.Fatalf("expected a wait for the larger reservation: %+v", r)
	}
	req.Sample.Disk[0].RoomBytes = 6 << 30
	check()
	e.tick()
	if d = find(check(), contract.ActStart); d == nil || d.Launch.Variant.MinScratch != 6<<30 {
		t.Fatalf("expected a resized foreground grant: %+v", d)
	}
	if err := e.complete("mac", "s", d.Ref, true, contract.OutcomeAccepted, nil); err != nil {
		t.Fatal(err)
	}
	req.Attempts = []contract.AttemptReport{{Ref: d.Ref, PrivateData: true, Phase: contract.PhaseExited}}
	if release := find(check(), contract.ActRelease); release == nil || !release.ResultAccepted {
		t.Fatal("lost completion reply left private custody unresolved")
	}
	req.Attempts = nil
	if e.job(job.ID).State != contract.StateSucceeded {
		t.Fatal("result not published")
	}
	// A builder started before an upgrade still blocks profile changes
	// through exact cleanup, even though it cannot receive a new offer.
	clear := contract.HostOff{Machine: "mac", Action: "clear_profile"}
	const grant = 3 << 30
	req.Environments = map[string]contract.EnvironmentPreparation{"isolated": {State: contract.EnvironmentBuilding, PrepareID: "prior"}}
	req.BuildRAM = grant
	check()
	if st, err := e.q.SetHostOff(e.ctx, off); err != nil || st.Quiescent {
		t.Fatalf("outstanding offer counted as drained: %+v %v", st, err)
	}
	if _, err := e.q.SetHostOff(e.ctx, clear); code(err) != "host_not_drained" {
		t.Fatalf("removed profile during builder cleanup: %v", err)
	}
	req.BuildCleanup = true
	req.Environments = map[string]contract.EnvironmentPreparation{"isolated": {
		State: contract.EnvironmentBuilding, PrepareID: "prior", CleanupElapsed: 4 * time.Minute,
		Cause: &contract.Cause{Code: contract.CauseBuildCleanup, Class: "host", Operation: "environment"},
	}}
	check()
	hold := func() *contract.BuildCleanupHold {
		t.Helper()
		st, err := e.q.HostState(e.ctx, "mac")
		if err != nil || st.Quiescent || len(st.Running) != 0 {
			t.Fatalf("cleanup after cancellation: %+v %v", st, err)
		}
		v, err := e.q.View(e.ctx)
		if err != nil || len(v.Machines) != 1 || !reflect.DeepEqual(v.Machines[0].BuildCleanup, st.BuildCleanup) {
			t.Fatalf("machine cleanup differs from host: %+v %v", v.Machines, err)
		}
		return st.BuildCleanup
	}
	e.clock.Advance(6 * time.Minute)
	if h := hold(); h == nil || h.Cause.Code != contract.CauseBuildCleanup ||
		h.Owner != contract.OwnerMycelium || h.By != nil || h.ReservedBytes != grant {
		t.Fatalf("elapsed time changed installer custody or ownership: %+v", h)
	}
	check()
	set.InteractiveReserveGB = 14
	if st, err := e.q.SetHostOff(e.ctx, set); err != nil || st.InteractiveReserveGB != 14 || st.Quiescent ||
		st.BuildCleanup == nil || st.BuildCleanup.ReservedBytes != grant {
		t.Fatalf("reserve edit changed builder cleanup: %+v %v", st, err)
	}
	report := req.Environments["isolated"]
	report.Cause = &contract.Cause{Code: contract.CauseBuildCleanup,
		Class: "host", Operation: "environment", DetailCode: contract.BuildCleanupStopFailed}
	req.Environments["isolated"] = report
	req.Environments["attempt/other/1"] = contract.EnvironmentPreparation{
		State: contract.EnvironmentBuilding, CleanupRAM: 1 << 30,
		Cause: &contract.Cause{Code: contract.CauseBuildCleanup, Class: "host", Operation: "environment"},
	}
	check()
	if h := hold(); h == nil || h.Owner != contract.OwnerOperator || h.Next == "" || h.ReservedBytes != grant+1<<30 {
		t.Fatalf("missing escalation after a proven stop failure: %+v", h)
	}
	req.Environments, req.BuildRAM = nil, 0
	check()
	if _, err := e.q.SetHostOff(e.ctx, clear); code(err) != "host_not_drained" {
		t.Fatalf("ignored outstanding installer cleanup: %v", err)
	}
	req.BuildCleanup = false
	check()
	if st, err := e.q.SetHostOff(e.ctx, clear); err != nil || st.InteractiveReserveGB != 0 || st.BuildCleanup != nil || !st.Quiescent {
		t.Fatalf("drain after builder cleanup: %+v %v", st, err)
	}
}

func TestHostProfileAdmission(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = func(s contract.Spec, ext *contract.Extension) ([]contract.Variant, error) {
		v, err := cpuVariants(s, ext)
		v[0].FirstRunHost = 2 << 30
		return v, err
	}
	e.reopen()
	e.checkin("m1", "s1")
	for _, request := range []contract.HostOff{
		{Machine: "m1", Off: true},
		{Machine: "m1", Action: "profile", InteractiveReserveGB: 8},
		{Machine: "m1"},
	} {
		if _, err := e.q.SetHostOff(e.ctx, request); err != nil {
			t.Fatal(err)
		}
	}
	j := e.submit(spec("one"))
	e.tick()
	// An owner burst between planning and the first offer must withhold it.
	sample := contract.Sample{At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 << 30, FreeBytes: 9 << 30}}}
	reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", SupportsSharedHost: true, Sample: sample})
	if err != nil || find(reply, contract.ActStart) != nil || sample.Pools[0].InteractiveReserveBytes != 0 {
		t.Fatalf("burst or changed raw sample: %+v %v", reply, err)
	}
	if got := e.job(j.ID); got.State != contract.StateQueued || got.Losses != 0 {
		t.Fatalf("burst did not release grant: %s losses %d", got.State, got.Losses)
	}
	e.checkin("m1", "s1")
	e.tick()
	reply = e.checkin("m1", "s1")
	d := find(reply, contract.ActStart)
	if d == nil || d.Launch.InteractiveReserveGB != 8 {
		t.Fatalf("missing shared grant: %+v", reply)
	}
	if again := find(e.checkin("m1", "s1"), contract.ActStart); again == nil || again.Launch.InteractiveReserveGB != 8 {
		t.Fatal("redelivery lost shared host priority")
	}
}

func TestHostProfileReserveChangesWithWorkInFlight(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = func(s contract.Spec, ext *contract.Extension) ([]contract.Variant, error) {
		v, err := cpuVariants(s, ext)
		v[0].FirstRunHost = 2 << 30
		return v, err
	}
	e.reopen()
	c := contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inventory, SupportsSharedHost: true,
		Sample: contract.Sample{FreeCPUs: 8, Pools: []contract.Pool{
			{Name: "ram", CapacityBytes: inventory.RAMBytes, FreeBytes: 30 << 30},
		}}}
	check := func() contract.CheckinReply {
		t.Helper()
		c.Sample.At = e.clock.Now()
		c.Sample.Sequence++
		r, err := e.q.Checkin(e.ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	check()
	profile := contract.HostOff{Machine: c.Machine, Action: "profile", InteractiveReserveGB: 8}
	for _, r := range []contract.HostOff{{Machine: c.Machine, Off: true}, profile, {Machine: c.Machine}} {
		if _, err := e.q.SetHostOff(e.ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	first := e.submit(spec("running"))
	e.tick()
	active := find(check(), contract.ActStart)
	if active == nil || active.Ref.Job != first.ID || active.Launch.InteractiveReserveGB != 8 {
		t.Fatalf("missing original offer: %+v", active)
	}
	c.Attempts = []contract.AttemptReport{running(active.Ref)}
	c.Sample.Attempts = []contract.AttemptReading{{Ref: active.Ref, Footprint: active.Launch.Expected}}
	c.Sample.Pools[0].FreeBytes = 12 << 30
	check()
	second := e.submit(spec("lost-reply"))
	e.tick()
	lost := find(check(), contract.ActStart)
	if lost == nil || lost.Ref.Job != second.ID || lost.Launch.InteractiveReserveGB != 8 {
		t.Fatalf("missing offer to lose: %+v", lost)
	}
	profile.InteractiveReserveGB = 16
	if st, err := e.q.SetHostOff(e.ctx, profile); err != nil || st.InteractiveReserveGB != 16 || st.Off != "" || st.Quiescent {
		t.Fatalf("live reserve edit: %+v %v", st, err)
	}
	assertHeld := func() {
		t.Helper()
		r := check()
		if find(r, contract.ActStart) != nil || find(r, contract.ActStop) != nil || find(r, contract.ActKill) != nil {
			t.Fatalf("raised reserve started or stopped work: %+v", r)
		}
		if j := e.job(first.ID); j.Attempt != active.Ref.Attempt || j.State != contract.StateRunning {
			t.Fatalf("lost the running attempt: %+v", j)
		}
		snap := e.snapshot()
		for _, a := range snap.Machines[0].Running {
			if a.Ref == active.Ref && maps.Equal(a.Expected, active.Launch.Expected) {
				return
			}
		}
		t.Fatalf("lost the running grant: %+v", snap.Machines[0].Running)
	}
	assertHeld()
	third := e.submit(spec("new"))
	e.tick()
	assertHeld()
	e.reopen()
	e.tick()
	assertHeld()
	if st, err := e.q.HostState(e.ctx, c.Machine); err != nil || st.InteractiveReserveGB != 16 {
		t.Fatalf("lost the reserve after queue restart: %+v %v", st, err)
	}
	if j := e.job(third.ID); j.State != contract.StateQueued || j.Attempt != 0 {
		t.Fatalf("planned new work below the reserve: %+v", j)
	}
	c.Sample.Pools[0].FreeBytes = 24 << 30
	if replay := find(check(), contract.ActStart); replay == nil || replay.Ref != lost.Ref || replay.Launch.InteractiveReserveGB != 16 {
		t.Fatalf("lost offer was not replayed with the new reserve: %+v", replay)
	}
	c.Attempts = append(c.Attempts, running(lost.Ref))
	e.tick()
	if next := find(check(), contract.ActStart); next == nil || next.Ref.Job != third.ID || next.Launch.InteractiveReserveGB != 16 {
		t.Fatalf("new work did not start when there was room again: %+v", next)
	}
}

func TestUnsharedPlacementAfterProfileRemoval(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	e.checkin("m1", "s1")
	// Keep the background planner from consuming the job between snapshots.
	e.q.planMu.Lock()
	defer e.q.planMu.Unlock()
	e.submit(spec("one"))
	before := e.snapshot()
	for _, r := range []contract.HostOff{
		{Machine: "m1", Off: true}, {Machine: "m1", Action: "profile", InteractiveReserveGB: 8},
		{Machine: "m1", Action: "clear_profile"}, {Machine: "m1"},
	} {
		if _, err := e.q.SetHostOff(e.ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	after := e.snapshot()
	if !reflect.DeepEqual(before.Machines, after.Machines) {
		t.Fatalf("profile leaked into unshared placement inputs: before=%+v after=%+v", before.Machines, after.Machines)
	}
	placement := func(s contract.Snapshot) []byte {
		p := e.cfg.Planner.Plan(s)
		if len(p.Starts) != 1 {
			t.Fatalf("expected a placement: %+v", p)
		}
		data, err := json.Marshal(p.Starts)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	if !bytes.Equal(placement(before), placement(after)) {
		t.Fatal("unshared placement changed")
	}
}

func TestHostMaintenanceStopsAndReportsQuiescence(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("x"))
	r := e.start("m1", "s1")
	if hs, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true}); err != nil || hs.Quiescent {
		t.Fatalf("maintenance lost an existing offer: %+v %v", hs, err)
	}
	if stop := find(e.checkin("m1", "s1", running(r)), contract.ActStop); stop != nil {
		t.Fatalf("maintenance without --stop interrupted the running attempt: %+v", stop)
	}
	hs, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true, Stop: true, Reason: "v7 cutover"})
	if err != nil || hs.Off != "v7 cutover" || hs.Quiescent {
		t.Fatalf("%+v %v", hs, err)
	}
	if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Action: "clear_profile"}); code(err) != "host_not_drained" {
		t.Fatalf("changed a profile during drain: %v", err)
	}
	if find(e.checkin("m1", "s1", running(r)), contract.ActStop) == nil {
		t.Fatal("no maintenance stop")
	}
	e.checkin("m1", "s1", contract.AttemptReport{Ref: r, Phase: contract.PhaseReleased, Started: true, StartedAt: &t0})
	e.checkin("m1", "s1")
	if hs, _ := e.q.HostState(e.ctx, "m1"); !hs.Quiescent {
		t.Fatalf("%+v", hs)
	}
	if got := e.job(j.ID); got.State != contract.StateQueued || got.Losses != 0 {
		t.Fatalf("%s", got.State)
	}
	e.tick()
	if find(e.checkin("m1", "s1"), contract.ActStart) != nil {
		t.Fatal("work started on a machine that is off")
	}
}

// rankPlanner is fakePlanner in rank order (tier, then ID), with a hook
// that runs while a pass plans and an optional required device.
type rankPlanner struct {
	inner  *fakePlanner
	during func(contract.Snapshot)
	device string
	fanOut string // the fixture project whose jobs share one fan-out slot
}

func (p *rankPlanner) Plan(s contract.Snapshot) contract.Plan {
	if p.during != nil {
		p.during(s)
	}
	if p.fanOut != "" && slices.ContainsFunc(s.Jobs, func(j contract.JobView) bool {
		return j.Project == p.fanOut && j.Running != nil
	}) {
		s.Jobs = slices.DeleteFunc(slices.Clone(s.Jobs), func(j contract.JobView) bool {
			return j.Project == p.fanOut && j.Running == nil && j.State == contract.StateQueued
		})
	}
	slices.SortStableFunc(s.Jobs, func(a, b contract.JobView) int {
		return cmp.Compare(contract.JobTier(a.Class, a.Priority), contract.JobTier(b.Class, b.Priority))
	})
	if p.device != "" {
		// This fixture needs one specific device. Let the first-fit
		// planner skip machines withholding it in this snapshot.
		s.Machines = slices.Clone(s.Machines)
		for i, m := range s.Machines {
			if reason := m.DevicesOff[p.device]; reason != "" {
				s.Machines[i].Off = reason
			}
		}
	}
	out := p.inner.Plan(s)
	if p.device != "" {
		for i := range out.Starts {
			out.Starts[i].Devices = []string{p.device}
		}
	}
	return out
}

// A job that ended keeps its room until its worker hands in the result. Status
// says what stops that instead of telling its owner to wait.
func TestStatusSaysWhatHoldsUpAnEndedJob(t *testing.T) {
	t.Parallel()
	for _, cancelled := range []bool{true, false} {
		e := newEnv(t)
		j := e.submit(spec("x"))
		r := e.start("m1", "s1")
		if cancelled {
			if _, err := e.q.Cancel(e.ctx, j.ID); err != nil {
				t.Fatal(err)
			}
		}
		exited := contract.AttemptReport{Ref: r, Phase: contract.PhaseExited, Started: true, StartedAt: &t0}
		e.checkin("m1", "s1", exited)
		if h := e.job(j.ID).Hold; h != nil && strings.Contains(h.Detail, "should have left") {
			t.Fatalf("called late at once: %+v", h)
		}
		exited.Held = "log spool: no space"
		for range 40 {
			e.clock.Advance(2 * time.Second)
			e.checkin("m1", "s1", exited)
		}
		e.tick()
		h := e.job(j.ID).Hold
		if h == nil || !strings.Contains(h.Detail, "should have left") || !strings.Contains(h.Detail, "log spool: no space") || !strings.Contains(h.Next, "m1") {
			t.Fatalf("cancelled %v: %+v", cancelled, h)
		}
	}
}

// B4: a restarted worker's rebind committed, and it died before custody
// named its session. Its successors name a session the queue replaced; the
// queue still hands them the attempt and accepts its held result.
func TestRestartBeforeCustodyUpdateKeepsTheResult(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("x"))
	r := e.start("m1", "s1")
	inv := inventory
	checkin := func(session, prev string, reports ...contract.AttemptReport) (contract.CheckinReply, error) {
		return e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: session, PreviousSession: prev, Inventory: &inv, Attempts: reports})
	}
	exited := contract.AttemptReport{Ref: r, Phase: contract.PhaseExited, Started: true, StartedAt: &t0}
	for _, s := range [][2]string{{"s2", "s1"}, {"s3", "s1"}, {"s4", "s2"}} { // each dies before its custody update
		reply, err := checkin(s[0], s[1], exited)
		if err != nil || len(reply.Stale) != 0 {
			t.Fatalf("%s after %s: %+v %v", s[0], s[1], reply, err)
		}
		if s[0] == "s3" {
			e.reopen()
		}
	}
	if err := e.complete("m1", "s4", r, true, "", nil); err != nil {
		t.Fatalf("held result refused: %v", err)
	}
	// Complete committed, but the worker still has the result. Only its
	// own attempt can settle it, even when a peer reports the same ref.
	ack, err := checkin("s4", "", exited)
	if d := find(ack, contract.ActRelease); err != nil || len(ack.Stale) != 0 || d == nil || !d.ResultAccepted {
		t.Fatalf("lost completion reply: %+v %v", ack, err)
	}
	if peer := e.checkin("m2", "other", exited); !slices.Equal(peer.Stale, []contract.AttemptRef{r}) || find(peer, contract.ActRelease) != nil {
		t.Fatalf("wrong worker confirmed transfer: %+v", peer)
	}
	if got := e.job(j.ID); got.State != contract.StateSucceeded {
		t.Fatalf("%s", got.State)
	}
	// Custody names s4 once it checks in without a previous session: the
	// replaced sessions no longer pass for this machine's worker.
	if _, err := checkin("s4", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := checkin("s5", "s1"); code(err) != "machine_session_conflict" {
		t.Fatalf("a settled lineage still admitted: %v", err)
	}
}

// #2932: a grant committed while its worker re-executed for an upgrade
// never reached the old process. The successor rebinds it, carries its
// start once RAM is read, and runs it to success without a fault.
func TestRestartKeepsAGrantTheOldProcessNeverSaw(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("granted"))
	e.checkin("m1", "s1")
	e.tick() // granted under s1 while its process re-executes
	got := e.job(j.ID)
	if got.Attempt != 1 || got.Session != "s1" {
		t.Fatalf("not granted to the old session: attempt %d session %s", got.Attempt, got.Session)
	}
	r := contract.AttemptRef{Job: j.ID, Attempt: 1}
	inv := inventory
	reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s2", PreviousSession: "s1", Inventory: &inv})
	if err != nil || len(reply.Stale) != 0 {
		t.Fatalf("successor: %+v %v", reply, err)
	}
	if d := find(reply, contract.ActStart); d != nil {
		t.Fatalf("successor received a start without a RAM reading: %+v", d)
	}
	reply, err = e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s2", SupportsSharedHost: true,
		Sample: contract.Sample{At: e.clock.Now(), LauncherPending: true, FreeCPUs: 8,
			Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}}})
	if err != nil || find(reply, contract.ActStart) != nil {
		t.Fatalf("queue offered a grant before the launcher was ready: %+v, %v", reply, err)
	}
	reply = e.checkin("m1", "s2")
	if d := find(reply, contract.ActStart); d == nil || d.Ref != r || d.Launch == nil {
		t.Fatalf("the unseen grant's start was not sent again: %+v", reply.Directives)
	}
	if got := e.job(j.ID); got.State != contract.StateRunning || got.Attempt != 1 || got.Session != "s2" {
		t.Fatalf("after the restart: %s attempt %d session %s", got.State, got.Attempt, got.Session)
	}
	e.checkin("m1", "s2", running(r))
	if err := e.complete("m1", "s2", r, true, "", nil); err != nil {
		t.Fatal(err)
	}
	if got := e.job(j.ID); got.State != contract.StateSucceeded || got.Attempt != 1 {
		t.Fatalf("%s attempt %d", got.State, got.Attempt)
	}
}

// An active fan-out parent holds its finished pieces' outputs: a piece that
// finished longer than retention ago still reaches the parent's result.
func TestActiveParentHoldsFinishedPieceOutputs(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	parent := spec("split")
	parent.Outputs = map[string]string{"out.txt": "out.txt"}
	parent.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a", Args: []string{"1"}}, {Key: "b", Args: []string{"2"}}}}
	pj := e.submit(parent)
	e.blobs.add(ref(7), ref(8))
	first := e.start("m1", "s1")
	if err := e.complete("m1", "s1", first, true, "", contract.FileManifest{"out.txt": ref(7)}); err != nil {
		t.Fatal(err)
	}
	e.reopen() // the hold survives a queue restart
	e.clock.Advance(73 * time.Hour)
	condemned, err := e.q.CondemnFiles(e.ctx, e.clock.Now().Add(-72*time.Hour))
	if err != nil || slices.Contains(condemned, ref(7)) {
		t.Fatalf("a finished piece's output condemned under its active parent: %v %v", condemned, err)
	}
	second := e.start("m1", "s1")
	if err := e.complete("m1", "s1", second, true, "", contract.FileManifest{"out.txt": ref(8)}); err != nil {
		t.Fatal(err)
	}
	got := e.job(pj.ID)
	if got.State != contract.StateSucceeded || len(got.OutputRefs) != 2 {
		t.Fatalf("parent %s outputs %v", got.State, got.OutputRefs)
	}
	if live, _ := e.q.CondemnFiles(e.ctx, e.clock.Now().Add(-72*time.Hour)); slices.Contains(live, ref(7)) {
		t.Fatal("the finished parent's result lost its retention")
	}
}

// A production job's relative start window pauses while it waits for the
// release of work stopped for it: a three-minute save does not fail it. The
// window binds again from the grant.
func TestProductionWindowPausesWhileItsPreemptionSaves(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = &rankPlanner{inner: e.planner}
	e.reopen()
	exp := spec("train")
	exp.Resumable, exp.CheckpointPolicy = true, "local_files"
	e.submit(exp)
	r := e.start("m1", "s1")
	p := spec("serve")
	p.Class, p.StartWindow = "production", "150s"
	prod := e.submit(p)
	e.planner.stop(contract.Stop{Ref: r, Cause: contract.StopPreempt, Save: true, Grace: 15 * time.Minute, For: prod.ID})
	e.tick()
	if find(e.checkin("m1", "s1", running(r)), contract.ActStop) == nil {
		t.Fatal("no preemption stop")
	}
	for range 6 { // the save takes three minutes
		e.clock.Advance(30 * time.Second)
		e.checkin("m1", "s1", running(r))
		e.tick()
	}
	if got := e.job(prod.ID); got.State != contract.StateQueued {
		t.Fatalf("production %s %s while its preemption saved", got.State, got.DiagnosticCode)
	}
	e.checkin("m1", "s1", contract.AttemptReport{Ref: r, Phase: contract.PhaseReleased, Started: true, StartedAt: &t0})
	e.tick()
	if d := find(e.checkin("m1", "s1"), contract.ActStart); d == nil || d.Ref.Job != prod.ID {
		t.Fatalf("start %+v, want production", d)
	}
	for range 6 { // granted, never started: the window binds again
		e.clock.Advance(30 * time.Second)
		e.checkin("m1", "s1")
		e.tick()
	}
	if got := e.job(prod.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
		t.Fatalf("a granted production job that never started: %s %s", got.State, got.DiagnosticCode)
	}
}

// Record retention (Zach, 2026-12-14): a finished job's records go 7 days
// after it finishes, logs in bounded writes; live and recent jobs stay, and
// what the job taught the planner stays in the learned state.
func TestRecordRetention(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	done := e.submit(spec("x"))
	ran := e.start("m1", "s1")
	if err := e.complete("m1", "s1", ran, true, contract.OutcomeAccepted, nil); err != nil {
		t.Fatal(err)
	}
	e.checkin("m1", "s1")
	e.checkin("m1", "s1")
	at := *e.stored(done.ID).FinishedAt
	if _, err := e.q.db.Write(func(tx *store.Tx) error {
		for i := range 2*pruneBatch + 500 {
			if _, err := tx.Append(store.Logs, store.LogRow{Job: done.ID, At: at, Text: "line"}, done.ID, at.Add(-time.Duration(i)).UnixNano()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(time.Hour)
	recent := e.submit(spec("y"))
	e.q.Cancel(e.ctx, recent.ID)
	live := e.submit(spec("z"))
	count := func(table, where string, args ...any) (n int) {
		t.Helper()
		if err := e.q.db.Read(func(tx *store.Tx) (err error) { n, err = tx.Count(table, where, args...); return }); err != nil {
			t.Fatal(err)
		}
		return n
	}
	e.clock.Advance(RecordRetention - 30*time.Minute)
	if err := e.q.PruneRecords(e.ctx); err != nil {
		t.Fatal(err)
	}
	if got := e.q.RecordRetentionHealth(); got.State != "idle" || got.JobsExamined != 1 || got.FamiliesDetached != 1 || got.JobsDetached != 1 || got.FamiliesDeferred != 0 || got.LastPass.IsZero() {
		t.Errorf("retention health %+v", got)
	}
	for _, c := range []struct {
		table, where string
		arg          any
		want         int
	}{
		{store.Jobs, "id = ?", done.ID, 0}, {store.Attempts, "job = ?", done.ID, 0}, {store.Logs, "job = ?", done.ID, 0},
		{store.Jobs, "id = ?", recent.ID, 1}, {store.Jobs, "id = ?", live.ID, 1}, {store.Observations, "n > ?", 0, 0},
		{"changes", "at < ?", e.clock.Now().Add(-HistoryRetention).UnixNano(), 0},
	} {
		if n := count(c.table, c.where, c.arg); n != c.want {
			t.Errorf("%s where %s %v: %d rows, want %d", c.table, c.where, c.arg, n, c.want)
		}
	}
	if got := e.job(live.ID); got.State.Terminal() {
		t.Fatalf("live job %s", got.State)
	}
	e.reopen()
	e.q.mu.Lock()
	folded, kept := e.q.learned.Folded, len(e.q.obs)
	e.q.mu.Unlock()
	if folded != 1 || kept != 0 {
		t.Fatalf("learned state folded %d, %d raw observations kept", folded, kept)
	}
	if e.q.interruption(e.q.machines["m1"]) <= 0 {
		t.Fatal("interruption estimate lost")
	}
}

// A stored job the variant compiler now refuses ends with the compiler's reason.
func TestRefusedSpecFailsWithTheRefusal(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("x"))
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return nil, &contract.APIError{Status: 400, Code: "job_environment_invalid", Message: "environment.lock_file must travel with the job"}
	}
	e.reopen()
	e.tick()
	got := e.job(j.ID)
	if got.State != contract.StateFailed || got.DiagnosticCode != "job_environment_invalid" || !strings.Contains(got.Reason, "lock_file") {
		t.Fatalf("job %+v", got)
	}
}

// §3.5: a save in the Python helper's PyTorch format (generation-N/
// myce-torch.pt alone beside its verified marker) resumes on any eligible
// target; any other save stays on the target that wrote it unless
// resume_compatibility lists more (#2853 blocker 9).
func TestPortableHelperSaveResumesOnAnyTarget(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	writer := contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"}
	save := func(files contract.FileManifest) []contract.ExecutionTarget {
		j := &store.Job{ID: "j", Spec: spec("train"), State: contract.StateQueued,
			Checkpoint: &store.Checkpoint{Generation: 3, Files: files, Target: writer}}
		e.q.mu.Lock()
		defer e.q.mu.Unlock()
		return e.q.jobView(j, nil).ResumeTargets
	}
	if got := save(contract.FileManifest{"generation-3/myce-torch.pt": ref(1)}); got != nil {
		t.Fatalf("portable helper save held to %v", got)
	}
	for _, files := range []contract.FileManifest{
		{"generation-3/model.bin": ref(1)},
		{"generation-3/myce-torch.pt": ref(1), "generation-3/rng.bin": ref(2)},
		{"generation-2/myce-torch.pt": ref(1)},
	} {
		if got := save(files); len(got) != 1 || got[0] != writer {
			t.Fatalf("%v resumes on %v, want only its writer", files, got)
		}
	}
}

func TestCheckpointRequiresTestedWriterAndReader(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	writer := contract.ExecutionTarget{OS: "linux", Arch: "arm64", Platform: "cpu"}
	reader := contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "cpu"}
	proof := func(target contract.ExecutionTarget) contract.ResumeTarget {
		return contract.ResumeTarget{Target: target, Environment: "none", ResultCheck: "compare-orders"}
	}
	rc := &contract.ResumeCompatibility{CheckpointFormat: "json", ResultContract: "orders"}
	j := &store.Job{ID: "j", Spec: spec("orders"), State: contract.StateQueued, Checkpoint: &store.Checkpoint{Generation: 1, Target: writer}}
	j.Spec.Resumable, j.Spec.CheckpointPolicy, j.Spec.ResumeCompatibility = true, "local_files", rc
	e.q.mu.Lock()
	defer e.q.mu.Unlock()
	e.q.variants[j.ID] = []contract.Variant{{Target: contract.ExecutionTarget{Platform: "cpu"}}}
	check := func(want ...contract.ExecutionTarget) {
		t.Helper()
		if got := e.q.jobView(j, nil).ResumeTargets; got == nil || !slices.Equal(got, want) {
			t.Errorf("resume targets %v, want %v", got, want)
		}
	}
	rc.Targets = []contract.ResumeTarget{proof(reader)}
	check(writer)
	rc.Targets = append(rc.Targets, proof(writer))
	check(writer, reader)
	j.Checkpoint.Target.Arch = "" // A missing writer fact must not match every architecture.
	check()
	j.Checkpoint.Target = writer
	rc.Targets[0].Target.Arch = ""
	check(writer)
	rc.Targets[0] = proof(reader)
	rc.Targets[0].Environment = "old-lock"
	check(writer)
	rc.Targets[0].Environment = "current-lock"
	j.Spec.Environment.LockFile = "requirements.txt"
	e.q.variants[j.ID][0].Environment = &contract.EnvironmentRecipe{Key: "current-lock"}
	check(writer)
	rc.Targets[1].Environment = "current-lock"
	check(writer, reader)
	// A registered platform-only extension may have exact restore tests
	// without making each execution a separate extension.
	j.Spec.ExtensionDigest = "portable-orders"
	j.Spec.Environment = contract.Environment{}
	rc.Targets[0].Environment, rc.Targets[1].Environment = "qualified", "qualified"
	x := contract.Extension{Digest: j.Spec.ExtensionDigest, Platforms: []string{"cpu"}}
	variants, err := buildenv.Variants(j.Spec, &x)
	must(t, err)
	must(t, j.Spec.ValidateResumeCompatibility(variants))
	e.q.variants[j.ID] = variants
	check(writer, reader)
}

// Round-8 B1, round-9 B5 and round-10: the worker starts a production job
// while the queue restarts, and reports it after the cutoff. The deadline
// waits for the machine's report as machine loss does, and judges the start
// by the worker's stamp of when the command began: a start inside the
// window is accepted, one after an absolute start_by fails the job and its
// result is not accepted, whether the start report or only the result says
// so. A check-in the worker built before the cutoff, still reporting no
// start, that reaches the reopened queue after it decides nothing; one
// built after the cutoff that reports no start fails the job. Silence
// preserves custody until the worker can report what happened.
func TestRestartJudgesAProductionStartByItsStamp(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name     string
		absolute bool
		late     bool // the command began after the cutoff
		silent   bool // a live grant stays unresolved past the restart grace
		onlyRes  bool // the result is the first the queue hears of the start
		inFlight bool // a pre-start check-in built before the cutoff arrives after it
		idle     bool // a check-in built after the cutoff still reports no start
	}{{name: "on time"}, {name: "silent", silent: true}, {name: "late", absolute: true, late: true}, {name: "late, result only", absolute: true, late: true, onlyRes: true},
		{name: "on time, pre-start check-in lands after the cutoff", inFlight: true}, {name: "late, pre-start check-in lands after the cutoff", absolute: true, late: true, inFlight: true},
		{name: "not started after the cutoff", idle: true}} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			p := spec("serve")
			const window = 150 * time.Second
			p.Class, p.StartWindow = "production", window.String()
			cutoff := e.clock.Now().Add(window)
			if c.absolute {
				p.StartBy = &cutoff
			}
			j := e.submit(p)
			e.checkin("m1", "s1")
			e.tick()
			d := find(e.checkin("m1", "s1"), contract.ActStart)
			if d == nil {
				t.Fatal("no start")
			}
			if d.Launch.StartBy == nil || !d.Launch.StartBy.Equal(cutoff) {
				t.Fatalf("launch start_by %v, want %v", d.Launch.StartBy, cutoff)
			}
			staging := contract.AttemptReport{Ref: d.Ref, Phase: contract.PhaseStaging}
			e.checkin("m1", "s1", staging)
			e.clock.Advance(window - 2*time.Second)
			built := e.clock.Now() // the in-flight check-in: no start yet
			e.clock.Advance(time.Second)
			e.reopen()
			e.clock.Advance(3 * time.Second)
			began := cutoff.Add(-time.Second)
			if c.late {
				began = e.clock.Now()
			}
			if c.inFlight {
				e.checkinAt(built, "m1", "s1", staging)
			}
			e.tick()
			if got := e.job(j.ID); got.State != contract.StateRunning {
				t.Fatalf("failed during the restart grace: %s %s", got.State, got.DiagnosticCode)
			}
			if c.idle {
				e.checkin("m1", "s1", staging)
				e.tick()
				if got := e.job(j.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
					t.Fatalf("no start reported after the cutoff: %s %s", got.State, got.DiagnosticCode)
				}
				return
			}
			if c.silent {
				e.clock.Advance(50 * time.Second)
				e.tick()
				if got := e.job(j.ID); got.State != contract.StateRunning || got.Attempt != d.Ref.Attempt {
					t.Fatalf("silence changed grant custody: %s attempt=%d", got.State, got.Attempt)
				}
				e.checkin("m1", "s1", staging) // a fresh report confirms no on-time start
				e.tick()
				if got := e.job(j.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
					t.Fatalf("reported no start after the cutoff: %s %s", got.State, got.DiagnosticCode)
				}
				return
			}
			if !c.onlyRes {
				r := running(d.Ref)
				r.StartedAt = &began
				e.checkin("m1", "s1", r)
				e.tick()
			}
			code := 0
			err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: d.Ref, Machine: "m1", Session: "s1", Success: true, ExitCode: &code,
				Released: true, Run: time.Minute, StartedAt: &began})
			got := e.job(j.ID)
			if c.late {
				if got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
					t.Fatalf("a start after the cutoff was accepted: %s %s (%v)", got.State, got.DiagnosticCode, err)
				}
				return
			}
			if err != nil || got.State != contract.StateSucceeded {
				t.Fatalf("on-time start: %s %s %v", got.State, got.DiagnosticCode, err)
			}
		})
	}
}

// Round-8 B2: an attempt lost with a stop pending settles as that stop. A
// worker confirming release leaves a yielded job paused, with no
// loss charged and no relaunch, and lets a cancellation finish.
func TestLostAttemptSettlesItsPendingStop(t *testing.T) {
	t.Parallel()
	replace := func(e *env) {
		inv := inventory
		if _, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s2", PreviousSession: "s1", Inventory: &inv}); err != nil {
			t.Fatal(err)
		}
	}
	silence := func(e *env) {
		e.clock.Advance(time.Minute)
		e.tick()
	}
	for name, lose := range map[string]func(*env){"replaced": replace, "lost": silence} {
		e := newEnv(t)
		s := spec("serve")
		s.Class, s.Resumable, s.CheckpointPolicy = "production", true, "local_files"
		j := e.submit(s)
		e.start("m1", "s1")
		one := 1
		if _, err := e.q.Pause(e.ctx, j.ID, contract.PauseJobRequest{Reason: "owner", Yield: true, Project: "p", IfAttempt: &one}); err != nil {
			t.Fatal(err)
		}
		lose(e)
		e.tick()
		if name == "lost" {
			if got := e.job(j.ID); got.State != contract.StateStopping {
				t.Fatalf("silence settled an unconfirmed stop: %s", got.State)
			}
			replace(e)
		}
		if got := e.job(j.ID); got.State != contract.StatePaused || got.Losses != 0 || got.InfrastructureRetries != 0 {
			t.Fatalf("%s: yield undone: %s losses=%d retries=%d", name, got.State, got.Losses, got.InfrastructureRetries)
		}
		if d := find(e.checkin("m1", "s2"), contract.ActStart); d != nil {
			t.Fatalf("%s: relaunched before resume", name)
		}

		e = newEnv(t)
		j = e.submit(spec("x"))
		e.start("m1", "s1")
		if c, _ := e.q.Cancel(e.ctx, j.ID); c.State != string(contract.StateStopping) {
			t.Fatalf("%s: %+v", name, c)
		}
		lose(e)
		if name == "lost" {
			replace(e) // the machine's worker comes back without it: released
		}
		c, _ := e.q.Cancel(e.ctx, j.ID)
		if c.State != string(contract.StateCancelled) || *c.Release != "confirmed" {
			t.Fatalf("%s: cancellation %s release=%s", name, c.State, *c.Release)
		}
		e.reopen()
		if got := e.job(j.ID); got.State != contract.StateCancelled {
			t.Fatalf("%s: after reopen %s", name, got.State)
		}
	}
}

func fanOutSpec() contract.Spec {
	s := spec("split")
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a", Args: []string{"1"}}, {Key: "b", Args: []string{"2"}}}}
	return s
}

// Round-8 B3: a timed fan-out pause ends at its time, parent and pieces
// together, also after the queue reopens.
func TestTimedFanOutPauseEnds(t *testing.T) {
	t.Parallel()
	for _, reopen := range []bool{false, true} {
		e := newEnv(t)
		pj := e.submit(fanOutSpec())
		until := t0.Add(time.Hour)
		if _, err := e.q.Pause(e.ctx, pj.ID, contract.PauseJobRequest{Reason: "hold", Until: &until}); err != nil {
			t.Fatal(err)
		}
		if reopen {
			e.reopen()
		}
		e.clock.Advance(time.Hour)
		e.tick()
		for _, id := range append([]string{pj.ID}, pj.FanOut.Children...) {
			if got := e.job(id); got.State != contract.StateQueued {
				t.Fatalf("reopen=%v: %s still %s after its pause ended", reopen, id, got.State)
			}
		}
	}
}

// Round-8 B3: a piece that returns to the queue while its fan-out is paused
// returns paused, and runs only after the parent resumes.
func TestPausedFanOutGrantsNoPiece(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	pj := e.submit(fanOutSpec())
	first := e.start("m1", "s1")
	p, err := e.q.Pause(e.ctx, pj.ID, contract.PauseJobRequest{Reason: "hold"})
	if err != nil {
		t.Fatal(err)
	}
	e.checkin("m2", "t1")
	e.clock.Advance(30 * time.Second) // m1 goes silent while the piece is stopping
	e.checkin("m2", "t1")
	e.tick()
	e.checkin("m1", "s1", contract.AttemptReport{Ref: first, Phase: contract.PhaseReleased})
	if got := e.job(first.Job); got.State != contract.StatePaused {
		t.Fatalf("lost piece of a paused fan-out is %s", got.State)
	}
	if d := find(e.checkin("m2", "t1"), contract.ActStart); d != nil {
		t.Fatalf("piece %s granted while its fan-out is paused", d.Ref.Job)
	}
	if _, err := e.q.Resume(e.ctx, pj.ID, contract.ResumeJobRequest{IfRevision: p.PauseRevision}); err != nil {
		t.Fatal(err)
	}
	e.tick()
	if d := find(e.checkin("m2", "t1"), contract.ActStart); d == nil {
		t.Fatal("no piece runs after the resume")
	}
}

// Round-8 NB2: fan-out pause and resume leave finished pieces unread and
// unwritten.
func TestFanOutPauseLeavesFinishedPiecesAlone(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	pj := e.submit(fanOutSpec())
	first := e.start("m1", "s1")
	if err := e.complete("m1", "s1", first, true, "", nil); err != nil {
		t.Fatal(err)
	}
	before := e.stored(first.Job).Revision
	p, err := e.q.Pause(e.ctx, pj.ID, contract.PauseJobRequest{Reason: "hold"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.q.Resume(e.ctx, pj.ID, contract.ResumeJobRequest{IfRevision: p.PauseRevision}); err != nil {
		t.Fatal(err)
	}
	if after := e.stored(first.Job).Revision; after != before {
		t.Fatalf("finished piece rewritten: revision %d -> %d", before, after)
	}
}

func TestFanOutStatusExplainsIndividuallyHeldPieces(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	parent := e.submit(fanOutSpec())
	pieces := parent.FanOut.Children
	if _, err := e.q.Pause(e.ctx, pieces[0], contract.PauseJobRequest{Reason: "verify the inputs"}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.q.Cancel(e.ctx, pieces[1]); err != nil {
		t.Fatal(err)
	}
	want := []contract.PieceHold{{Count: 1, Hold: *e.job(pieces[0]).Hold}}
	if got := e.job(parent.ID).PieceHolds; !reflect.DeepEqual(got, want) {
		t.Fatalf("parent holds = %+v, want %+v", got, want)
	}
	if got := e.job(parent.ID).Reason; got != "0/2 pieces accepted, 1 paused, 1 cancelled" {
		t.Fatalf("parent reason = %q", got)
	}
	if got := e.job(pieces[0]).Reason; got != "paused: verify the inputs" {
		t.Fatalf("pause reason = %q", got)
	}
}

func TestSubmitWheelLockRequiresCapableWorkerOnRoute(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Variants, e.cfg.Planner = buildenv.Variants, pour.New()
	e.reopen()
	s := spec("python")
	s.Environment = contract.Environment{Backend: "uv", Python: "3.12", LockFile: "pylock.toml", Files: map[string][]byte{
		"pylock.toml": []byte("lock-version = '1.0'\ncreated-by = 'uv'\n[[packages]]\nname = 'fixture'\nversion = '1.0'\narchive = {url = 'https://files.pythonhosted.org/fixture-1.0-py3-none-any.whl', hashes = {sha256 = '" + strings.Repeat("a", 64) + "'}}\n"),
	}}
	early := e.submit(s)
	e.checkin("m1", "s1")
	e.tick()
	if job := e.job(early.ID); job.Hold == nil || job.Hold.Kind != contract.ReasonCantRunAnywhere ||
		!strings.Contains(job.Hold.Detail, "no verified wheel images") {
		t.Fatalf("job without wheel image support: %+v", job.Hold)
	}
	inv := inventory
	inv.WheelImages = true
	if _, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m2", Session: "s2", Inventory: &inv,
		Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8}}); err != nil {
		t.Fatal(err)
	}
	got := e.submit(s)
	if got.State != contract.StateQueued {
		t.Fatalf("job with a capable worker: %+v", got)
	}
	e.checkin("m2", "s2")
	e.tick()
	if job := e.job(got.ID); job.Hold == nil || job.Hold.Kind != contract.ReasonCantRunAnywhere {
		t.Fatalf("job after the last worker lost wheel image support: %s", job.Reason)
	}
}

func TestInteractiveLaunchProofBelongsToOneGrant(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("serve")
	s.Class = "interactive"
	e.submit(s)
	ref := e.start("m1", "s1")
	report := running(ref)
	report.LaunchProofSHA256 = strings.Repeat("a", 64)
	e.checkin("m1", "s1", report)
	e.reopen()
	changed := report
	changed.LaunchProofSHA256 = strings.Repeat("b", 64)
	e.checkin("m1", "s1", changed)
	view, err := e.q.View(e.ctx)
	if err != nil || len(view.Machines) != 1 || len(view.Machines[0].Running) != 1 {
		t.Fatalf("expected one running grant: %v", err)
	}
	if got := view.Machines[0].Running[0]; got.Ref != ref || got.LaunchProofSHA256 != report.LaunchProofSHA256 {
		t.Fatal("launch proof changed on replay or duplicate check-in")
	}
}

func TestJobStatusReportsEnvironmentViewBeforeAndAfterCompletion(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		report *contract.EnvironmentView
	}{
		{"running", &contract.EnvironmentView{Reason: "no verified image is ready"}},
		{"fast completion", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			job := e.submit(spec("echo"))
			ref := e.start("m1", "s1")
			view := &contract.EnvironmentView{Reason: "no verified image is ready"}
			if tc.report != nil {
				now := e.clock.Now()
				e.checkin("m1", "s1", contract.AttemptReport{Ref: ref, Phase: contract.PhaseRunning, StartedAt: &now, EnvironmentView: tc.report})
				if j := e.job(job.ID); j.EnvironmentView == nil || *j.EnvironmentView != *view {
					t.Fatalf("running job view = %+v", j.EnvironmentView)
				}
			}
			if err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: ref, Machine: "m1", Session: "s1", Success: true, Released: true, EnvironmentView: view}); err != nil {
				t.Fatal(err)
			}
			e.reopen()
			if j := e.job(job.ID); j.State != contract.StateSucceeded || j.EnvironmentView == nil || *j.EnvironmentView != *view {
				t.Fatalf("completed job state = %s, view = %+v", j.State, j.EnvironmentView)
			}
		})
	}
}

func TestVolumeAdmissionSessionReplacement(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	inv := inventory
	s := spec("volume")
	s.Disk = &contract.DiskNeeds{ScratchBytes: 4 << 30}
	j := e.submit(s)
	check := func(session, previous string, pending uint64, stale bool) *contract.Directive {
		t.Helper()
		c := contract.Checkin{Machine: "m", Session: session, PreviousSession: previous, Inventory: &inv, SupportsSharedHost: true,
			Sample: contract.Sample{At: e.clock.Now(), DiskAt: e.clock.Now(), DiskStale: stale, FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}},
				Disk: []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, TotalBytes: 100 << 30, RoomBytes: 6 << 30, LentBytes: 60 << 30, FreeBytes: 46 << 30,
					Writes: []contract.PendingWrite{{ID: 1, Peak: 4 << 30, Remaining: pending}}}}}}
		reply, err := e.q.Checkin(e.ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return find(reply, contract.ActStart)
	}
	check("old", "", 0, false)
	e.tick()
	if got := e.job(j.ID); got.Attempt != 1 || got.Session != "old" {
		t.Fatalf("missing original grant: %v", got.State)
	}
	e.q.planMu.Lock()
	defer e.q.planMu.Unlock()
	if d := check("new", "old", 4<<30, true); d != nil {
		t.Fatal("stale disk evidence delivered a grant")
	}
	if got := e.job(j.ID); got.Attempt != 1 || got.State != contract.StateRunning {
		t.Fatal("stale disk evidence withdrew a grant")
	}
	if d := check("new", "", 4<<30, false); d != nil {
		t.Fatal("new session reused a prior receipt with the same local ID")
	}
	if got := e.job(j.ID); got.State != contract.StateQueued || got.Starts != 0 {
		t.Fatalf("fresh refusal did not requeue: %v", got.State)
	}
}

func TestVolumeAdmissionReclaim(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	inv := inventory
	s := spec("volume")
	s.Disk = &contract.DiskNeeds{ScratchBytes: 4 << 30}
	e.submit(s)
	check := func(id string, free uint64) contract.CheckinReply {
		t.Helper()
		c := contract.Checkin{Machine: id, Session: "s", Inventory: &inv, SupportsSharedHost: true,
			Sample: contract.Sample{At: e.clock.Now(), DiskAt: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}},
				Disk: []contract.DiskVolume{
					{ID: "state", StateRoot: true, TotalBytes: 100 << 30, RoomBytes: free, LentBytes: 60 << 30, FreeBytes: (40 << 30) + free, Writes: []contract.PendingWrite{{ID: 1, Peak: 3 << 30, Remaining: 2 << 30}}},
					{ID: "cache", CacheRoot: true, TotalBytes: 100 << 30, LentBytes: 60 << 30, FreeBytes: 41 << 30, RoomBytes: 1 << 30},
				}}}
		reply, err := e.q.Checkin(e.ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	check("a", 5<<30)
	check("b", 5<<30)
	e.tick()
	for _, id := range []string{"a", "b"} {
		reply := check(id, 5<<30)
		if len(reply.DiskNeed) != 1 || reply.DiskNeed["state"] != 4<<30 {
			t.Fatalf("worker %s wanted %v", id, reply.DiskNeed)
		}
	}
	check("b", 6<<30)
	e.tick()
	if find(check("b", 6<<30), contract.ActStart) == nil {
		t.Fatal("reclaimed peer never started")
	}
}

func TestVolumeAdmissionRejectsOldReceipts(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	now := e.clock.Now()
	v := contract.DiskVolume{ID: "both", StateRoot: true, CacheRoot: true, FreeBytes: 50 << 30, RoomBytes: 10 << 30, LentBytes: 60 << 30, TotalBytes: 100 << 30,
		Writes: []contract.PendingWrite{{ID: 1, Peak: 5, Remaining: 5}}}
	c := contract.Checkin{Machine: "m", Session: "s", Inventory: &inventory, Sample: contract.Sample{At: now, DiskAt: now, Disk: []contract.DiskVolume{v}}}
	if _, err := e.q.Checkin(e.ctx, c); err != nil {
		t.Fatal(err)
	}
	e.q.mu.Lock()
	defer e.q.mu.Unlock()
	c.Sample.DiskAt = now.Add(-time.Second)
	c.Sample.Disk = []contract.DiskVolume{{ID: "both", StateRoot: true, CacheRoot: true}}
	if got := e.q.diskReport(c).Sample; !got.DiskStale || !got.DiskAt.Equal(now) || len(got.Disk[0].Writes) != 1 {
		t.Fatal("old sample erased newer promises")
	}
	c.Sample.DiskAt = now.Add(time.Second)
	v.Writes = append(v.Writes, v.Writes[0])
	c.Sample.Disk = []contract.DiskVolume{v}
	if !e.q.diskReport(c).Sample.DiskStale {
		t.Fatal("duplicate receipt passed validation")
	}
}

func TestResolveSeesActiveHostReservation(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Variants = func(s contract.Spec, x *contract.Extension) ([]contract.Variant, error) {
		vs, err := cpuVariants(s, x)
		vs[0].Exclusive = true
		return vs, err
	}
	e.reopen()
	e.submit(spec("private-command"))
	ref := e.start("one", "session")
	v, err := e.q.View(e.ctx)
	must(t, err)
	must(t, e.complete("one", "session", ref, true, contract.OutcomeAccepted, nil))
	next, err := e.q.View(e.ctx)
	must(t, err)
	// Resolve the earlier snapshot after release. It must still account
	// for the job and reveal only the obstruction.
	for _, view := range []contract.View{v, next} {
		reply, err := buildenv.Resolve(e.ctx, []byte(`{"spec":{"needs":{"platform":{"required":["cpu"]},"memory_gb":1}}}`), view)
		must(t, err)
		target := reply.(buildenv.ResolveReport).Targets[0]
		wait := target.ResourceWait
		if !target.Eligible || (view.Seq == v.Seq && wait != "a running attempt has exclusive use of the machine") || (view.Seq == next.Seq && wait != "") {
			t.Fatalf("at %d got %+v", view.Seq, target)
		}
	}
}

func TestStandaloneViewRetentionDuringWrite(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	if v, err := e.q.View(t.Context()); err != nil || v.Retained != 0 {
		t.Fatal(v.Retained, err)
	}
	task := spec("task")
	task.Files = contract.FileManifest{"in": ref(1)}
	e.blobs.add(ref(1))
	job := e.submit(task)
	if _, err := e.q.Cancel(t.Context(), job.ID); err != nil {
		t.Fatal(err)
	}
	e.q.wg.Wait()
	e.clock.Advance(e.q.resultRetention())
	cutoff := e.clock.Now()
	var view contract.View
	var viewErr error
	done := make(chan struct{})
	base := e.q.EventSequence()
	seq, err := e.q.db.Write(func(tx *store.Tx) error {
		go func() {
			defer close(done)
			view, viewErr = e.q.View(t.Context())
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("View waited for the standalone writer")
		}
		e.clock.Advance(time.Nanosecond)
		return tx.Put(store.Settings, "example", 1)
	})
	if err != nil {
		t.Fatal(err)
	}
	<-done
	if viewErr != nil || view.Seq != base || view.At != cutoff ||
		view.Retained != 1 || len(view.Jobs) != 1 || view.Jobs[0].ID != job.ID {
		t.Fatalf("lost view at retention cutoff: %+v %v", view, viewErr)
	}
	// A read with no intervening job change must not open another SQLite
	// transaction, and history is kept without its input files.
	closed, err := store.Open(filepath.Join(t.TempDir(), "closed.db"), e.clock)
	must(t, err)
	must(t, closed.Close())
	e.q.mu.RLock()
	db := e.q.db
	e.q.db = closed // any read fails
	again, err := e.q.view(cutoff, seq, e.q.mu.RUnlock)
	e.q.db = db
	if err != nil || len(again.Jobs) != 1 || again.Jobs[0].Spec.Run.Command[0] != "task" || again.Jobs[0].Spec.Files != nil {
		t.Fatal(again.Jobs, err)
	}
	if later, err := e.q.View(t.Context()); err != nil || later.Seq != seq || len(later.Jobs) != 0 {
		t.Fatalf("next view retained expired job: %+v %v", later, err)
	}
}

// An ephemeral fan-out piece that waits on another job keeps worker_data
// through submission, freezing and launch, and an attempt the queue
// abandons ends with the host's deletion receipt, shown as pending until
// the receipt arrives.
func TestEphemeralDependentPieceAbandonedAttemptReceipt(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	upstream := spec("split")
	upstream.Outputs = map[string]string{"out.txt": "out.txt"}
	uj := e.submit(upstream)
	parent := spec("name")
	parent.Advanced = &contract.Advanced{WorkerData: contract.WorkerDataEphemeral}
	parent.After = &contract.PieceDependency{Job: uj.ID, Outputs: map[string]string{"in.txt": "out.txt"}}
	parent.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a", Args: []string{"1"}}}}
	pj := e.submit(parent)
	child := pj.FanOut.Children[0]
	if got := e.stored(child).Spec.WorkerData; got != contract.WorkerDataEphemeral {
		t.Fatalf("frozen piece worker_data = %q", got)
	}
	if got := e.job(child).Spec.WorkerData; got != contract.WorkerDataEphemeral {
		t.Fatalf("status hides worker_data: %q", got)
	}
	e.blobs.add(ref(7))
	up := e.start("m1", "s")
	must(t, e.complete("m1", "s", up, true, "", contract.FileManifest{"out.txt": ref(7)}))
	for _, id := range []string{pj.ID, child} {
		if ready := e.job(id).Dependency.ReadyAt; ready == nil || !ready.Equal(e.clock.Now()) {
			t.Fatalf("%s missing inherited binding time: %v", id, ready)
		}
	}
	e.checkin("m1", "s")
	e.tick()
	d := find(e.checkin("m1", "s"), contract.ActStart)
	if d == nil || d.Ref.Job != child || d.Launch.WorkerData != contract.WorkerDataEphemeral || d.Launch.Inputs["in.txt"] != ref(7) {
		t.Fatalf("piece launch lost worker_data or its dependency: %+v", d)
	}
	e.checkin("m1", "s", running(d.Ref))
	e.clock.Advance(machineLossGrace + time.Second) // the host stops checking in
	e.tick()
	e.clock.Advance(machineLossGrace + time.Second) // and the expiry settles
	e.tick()
	r := contract.AttemptReport{Ref: d.Ref, PrivateData: true, Phase: contract.PhaseExited}
	release := find(e.checkin("m1", "s", r), contract.ActRelease)
	if release == nil || !release.ResultAbandoned {
		t.Fatalf("abandoned attempt not released for discard: %+v", release)
	}
	if got := e.job(child).WorkerDataPending; got[d.Ref.Attempt] != "m1" {
		t.Fatalf("pending deletion not shown: %v", got)
	}
	// An older worker's exit report alone still leaves custody to settle.
	if st, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true}); err != nil || st.Quiescent || len(st.WaitingFor) == 0 {
		t.Fatalf("unsettled exit lost its waiting reason: %+v %v", st, err)
	}
	r.DiskCleanupSince, r.FilesStay, r.Held = e.clock.Now(), true, "permission denied"
	if reply := e.checkin("m1", "s", r); len(reply.ReleaseAcks) != 0 || len(reply.DeletionAcks) != 0 {
		t.Fatalf("disk cleanup acknowledged as deletion: %+v", reply)
	}
	if st, err := e.q.HostState(e.ctx, "m1"); err != nil || !st.Quiescent || len(st.DiskCleanup) != 1 {
		t.Fatalf("abandoned attempt still holds the host: %+v %v", st, err)
	}
	if got := e.job(child); got.WorkerDataPending[d.Ref.Attempt] != "m1" || got.WorkerDataDeletions[d.Ref.Attempt].Verified {
		t.Fatalf("abandoned attempt lost its deletion obligation: %v %v", got.WorkerDataPending, got.WorkerDataDeletions)
	}
	r.DiskCleanupSince, r.FilesStay, r.Held = time.Time{}, false, ""
	r.Phase, r.Deletion = contract.PhaseReleased, &contract.DeletionReceipt{Machine: "m1", Verified: true, At: t0,
		Removed: []string{"attempt_tree", "custody_payload"}}
	if reply := e.checkin("m1", "s", r); !slices.Contains(reply.DeletionAcks, d.Ref) {
		t.Fatalf("abandoned attempt's receipt not acknowledged: %+v", reply)
	}
	got := e.job(child)
	if rc, ok := got.WorkerDataDeletions[d.Ref.Attempt]; !ok || !rc.Verified || len(got.WorkerDataPending) != 0 {
		t.Fatalf("receipt %v pending %v", got.WorkerDataDeletions, got.WorkerDataPending)
	}
}

// An ephemeral production attempt still staging when its start window
// closes is stopped with the job; its cancelled result settles the release
// and the host's deletion receipt is recorded, never left pending.
func TestEphemeralStartDeadlineAttemptEndsWithReceipt(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("x")
	s.Class, s.StartWindow = "production", "30s"
	s.Advanced = &contract.Advanced{WorkerData: contract.WorkerDataEphemeral}
	j := e.submit(s)
	e.checkin("m1", "s1")
	e.tick()
	st := find(e.checkin("m1", "s1"), contract.ActStart)
	if st == nil {
		t.Fatal("machine was not offered the job")
	}
	staging := contract.AttemptReport{Ref: st.Ref, Phase: contract.PhaseStaging, PrivateData: true}
	e.clock.Advance(31 * time.Second) // the command never starts
	e.checkin("m1", "s1", staging)
	e.tick()
	if got := e.job(j.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
		t.Fatalf("after the start window: %s %q", got.State, got.DiagnosticCode)
	}
	if find(e.checkin("m1", "s1", staging), contract.ActStop) == nil {
		t.Fatal("the failed job's attempt was not stopped")
	}
	// The failed job has left the live set: its result is refused.
	err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: st.Ref, Machine: "m1", Session: "s1", Outcome: contract.OutcomeCancelled,
		Cause: &contract.Cause{Operation: "stop", Class: "cancelled", Code: "cancel"}, Released: true})
	if !errors.Is(err, contract.ErrStale) {
		t.Fatalf("result for the failed job: %v", err)
	}
	exited := contract.AttemptReport{Ref: st.Ref, Phase: contract.PhaseExited, PrivateData: true}
	if d := find(e.checkin("m1", "s1", exited), contract.ActRelease); d == nil || !d.ResultAbandoned {
		t.Fatalf("stopped attempt of a failed job not released: %+v", d)
	}
	done := contract.AttemptReport{Ref: st.Ref, Phase: contract.PhaseReleased, PrivateData: true,
		Deletion: &contract.DeletionReceipt{Machine: "m1", Verified: true, At: t0, Removed: []string{"attempt_tree", "custody_payload"}}}
	e.checkin("m1", "s1", done)
	if reply := e.checkin("m1", "s1", done); !slices.Contains(reply.DeletionAcks, st.Ref) {
		t.Fatalf("receipt not acknowledged: %+v", reply)
	}
	if got := e.job(j.ID); got.WorkerDataDeletions[st.Ref.Attempt].Machine != "m1" || len(got.WorkerDataPending) != 0 {
		t.Fatalf("receipt %v pending %v", got.WorkerDataDeletions, got.WorkerDataPending)
	}
}

// A power cut while a new queue claims its folder leaves the marker's
// temporary file, and the next start must still open.
func TestClaimStateRootAfterPowerCut(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".myce-format.tmp-1"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for range 2 { // claims it, then finds its own marker
		if err := claimStateRoot(dir, "queue.db"); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "other"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, ".myce-format")); err != nil {
		t.Fatal(err)
	}
	if err := claimStateRoot(dir, "queue.db"); err == nil {
		t.Error("claimed a folder that holds something else")
	}
}

// A machine that only held a copy has no marker when it first runs the queue. A
// later release may have left its proof there.
func TestClaimStateRootOfAStandby(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, store.StandbyDir), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, store.ProofFile), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := claimStateRoot(dir, "queue.db"); err != nil {
		t.Error(err)
	}
}

// An older registration holds its files once, beside its environments.
func TestOpenRestoresExtensionFiles(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	x := contract.Extension{Name: "tool", Version: "1", Digest: "old", Files: map[string][]byte{"env/uv.lock": []byte("lock"), "env/pyproject.toml": []byte("project")},
		Variants: []contract.ExtensionVariant{{Environments: map[string]contract.EnvironmentRecipe{"main": {Backend: "uv", LockFile: "env/uv.lock"}}}}}
	must(t, e.q.write(func(tx *store.Tx) error {
		return tx.Put(store.Extensions, x.Digest, store.RegisteredExtension{Extension: x, RegistrationOrder: 1})
	}))
	must(t, e.q.Close())
	e.open()
	got, err := e.q.Extension(t.Context(), x.Digest)
	must(t, err)
	if files := got.Variants[0].Environments["main"].Files; string(files["uv.lock"]) != "lock" {
		t.Fatalf("the environment has %d files", len(files))
	}
}

func TestClosedIdleSpellKeepsLastObservationTime(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	apply := func(p contract.Plan) {
		t.Helper()
		e.clock.Advance(p.At.Sub(e.clock.Now()))
		e.q.mu.Lock()
		defer e.q.mu.Unlock()
		publish, err := e.q.apply(p)
		must(t, err)
		publish()
	}
	observed := contract.Plan{
		At: t0,
		Idle: []contract.IdleSlot{
			{Machine: "worker", Slot: "cuda:0", Job: "job", Opportunity: true},
		},
		Capacity: []contract.CapacityAction{
			{Machine: "worker", Slots: []string{"cuda:0"}, Job: "job", Project: "project", Cause: contract.CapacityPin},
		},
	}
	apply(observed)
	observed.At = t0.Add(2 * time.Second)
	apply(observed)
	closedAt := t0.Add(9 * time.Second)
	apply(contract.Plan{At: closedAt})
	history, err := e.q.CapacityHistory(t0, closedAt)
	must(t, err)
	count := 0
	for _, entry := range history {
		if entry.Slot == "cuda:0" {
			count++
			if !entry.At.Equal(observed.At) || !entry.Since.Equal(t0) {
				t.Fatalf("closed spell timestamps %+v", entry)
			}
		}
	}
	if count != 1 {
		t.Fatalf("expected one closed spell in %+v", history)
	}
}

func TestIdleReasonSpellRunsUntilThePlanThatChangesIt(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	for _, step := range []struct {
		after  time.Duration
		reason string
	}{{0, contract.CapacityMemory}, {3 * time.Second, contract.CapacityMemory}, {4 * time.Second, contract.IdleCores}, {9 * time.Second, ""}} {
		e.clock.Advance(t0.Add(step.after).Sub(e.clock.Now()))
		e.q.mu.Lock()
		publish, err := e.q.apply(contract.Plan{At: t0.Add(step.after), DeviceFits: []contract.DeviceFit{{Machine: "worker", Slot: "cpu", Reason: step.reason}}})
		must(t, err)
		publish()
		e.q.mu.Unlock()
	}
	end := t0.Add(9 * time.Second)
	history, err := e.q.CapacityHistory(t0, end)
	must(t, err)
	v := contract.View{At: end, CapacityHistory: history}
	want := []contract.IdleReason{{Slot: "cpu", Reason: contract.IdleCores, Hours: 5.0 / 3600}, {Slot: "cpu", Reason: contract.CapacityMemory, Hours: 4.0 / 3600}}
	if got := v.IdleBy(t0, end)["worker"]; !slices.Equal(got, want) {
		t.Fatalf("idle hours %+v, want %+v", got, want)
	}
}

func TestStagedCancelPublishesOnlyAfterCommit(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	job := e.submit(spec("run"))
	id := store.AttemptID(e.start("m1", "s1"))
	q := e.q
	q.mu.Lock()
	defer q.mu.Unlock()
	revision := q.jobs[job.ID].Revision
	w, err := q.stage(func(w *txn) error {
		q.cancel(w, w.job(job.ID), "cancel requested")
		return nil
	})
	if err != nil || w == nil {
		t.Fatalf("stage cancellation: %v", err)
	}
	if q.storedJob(job.ID).CancelledAt != nil {
		t.Fatal("staged cancellation was stored")
	}
	_, err = q.db.Write(w.persist)
	must(t, err)
	if live := q.jobs[job.ID]; live.CancelledAt != nil || live.Revision != revision || q.attempts[id].Stop != nil {
		t.Fatal("cancellation reached memory before it was installed")
	}
	w.install()
	stored, live := q.storedJob(job.ID), q.jobs[job.ID]
	if stored.CancelledAt == nil || live.CancelledAt == nil || !stored.CancelledAt.Equal(*live.CancelledAt) ||
		stored.Revision != revision+1 || live.Revision != stored.Revision || q.attempts[id].Stop == nil ||
		q.attempts[id].Stop.Cause != contract.StopCancel {
		t.Fatal("installed cancellation differs from the committed decision")
	}
	var attempt store.Attempt
	must(t, q.db.Read(func(tx *store.Tx) error {
		_, err := tx.Get(store.Attempts, id, &attempt)
		return err
	}))
	if attempt.Stop == nil || *attempt.Stop != *q.attempts[id].Stop {
		t.Fatalf("durable stop differs from published attempt: %+v", attempt.Stop)
	}
}

func TestReplacedCheckpointRetention(t *testing.T) {
	t.Parallel()
	t.Run("distinct", func(t *testing.T) { replacedCheckpointRetention(t, false) })
	t.Run("rolling", func(t *testing.T) { replacedCheckpointRetention(t, true) })
}

func replacedCheckpointRetention(t *testing.T, rolling bool) {
	e := newEnv(t)
	s := spec("train")
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	e.submit(s)
	at := e.start("a", "s1")
	const bytes = 4_600_000_000
	payload := func(n int) contract.FileRef {
		r := ref(n)
		r.SizeBytes = bytes
		return r
	}
	save := func(at contract.AttemptRef, m string, n int, extra ...contract.FileRef) {
		t.Helper()
		p := contract.CheckpointPublication{Ref: at, Machine: m, Session: "s1", Marker: ref(100 + n),
			Checkpoint: contract.FileCheckpoint{Generation: int64(n), Files: contract.FileManifest{}}}
		for i, r := range append([]contract.FileRef{payload(n), ref(200)}, extra...) {
			p.Checkpoint.Files[fmt.Sprintf("generation-%d/%d", n, i)] = r
			e.blobs.add(r)
		}
		must(t, e.q.FileStored(e.ctx, payload(n)))
		must(t, e.q.FileStored(e.ctx, p.Marker))
		e.blobs.add(p.Marker)
		ack, err := e.q.PublishCheckpoint(e.ctx, p)
		must(t, err)
		if !ack.Accepted {
			t.Fatalf("save %d refused: %+v", n, ack)
		}
	}
	sweep := func() {
		t.Helper()
		gone, err := e.q.CondemnFiles(e.ctx, time.Time{})
		must(t, err)
		e.blobs.expire(gone...)
		must(t, e.q.FinishFileSweep(e.ctx, gone))
	}
	for n := 1; n <= 42; n++ {
		var previous []contract.FileRef
		if rolling && n > 1 {
			previous = append(previous, payload(n-1))
		}
		e.clock.Advance(time.Second)
		save(at, "a", n, previous...)
		before, err := e.q.OldestFiles()
		must(t, err)
		want := 5 // two payloads, two markers and the fixed shared file
		if rolling && n > 2 {
			want++
		}
		if n > 1 && len(before) != want {
			t.Fatalf("before sweep %d: %v", n, before)
		}
		sweep()
		files, err := e.q.OldestFiles()
		must(t, err)
		expected := append(previous, payload(n), ref(200), ref(100+n))
		if len(files) != len(expected) {
			t.Fatalf("after generation %d: %v", n, files)
		}
		for _, f := range expected {
			if !slices.Contains(files, f) {
				t.Fatalf("generation %d lost %v", n, f)
			}
		}
	}
	e.expire(at)
	e.checkin("b", "s1")
	e.tick()
	d := find(e.checkin("b", "s1"), contract.ActStart)
	if d == nil || resumes(d) != 42 || d.Launch.Resume.Files["generation-42/0"] != payload(42) {
		t.Fatalf("after losing the worker: %+v", d)
	}
	at = d.Ref
	// Even if publication beats the worker's start report, keep the launch
	// files for the entire restore, including across a restart.
	save(at, "b", 43)
	sweep()
	e.reopen()
	sweep()
	if !e.blobs.have[payload(42).SHA256] {
		t.Fatal("swept the restore in progress")
	}
	e.checkin("b", "s1", running(at))
	sweep()
	if !e.blobs.have[payload(42).SHA256] || !e.blobs.have[payload(43).SHA256] {
		t.Fatal("restart lost the restore or latest save")
	}

	// The finished job is no longer in memory. Its result has its own
	// retention even when another save names the same bytes afterwards.
	e.submit(spec("produce"))
	producer := e.start("c", "s1")
	e.blobs.add(ref(300))
	must(t, e.complete("c", "s1", producer, true, contract.OutcomeAccepted, contract.FileManifest{"before": ref(300), "after": payload(43)}))
	// A different sender has confirmed these bytes but has yet to submit.
	reused := ref(301)
	e.blobs.add(reused)
	must(t, e.q.FileStored(e.ctx, reused))
	if ok, err := e.q.FileReused(e.ctx, reused); !ok || err != nil {
		t.Fatalf("reuse: %v, %v", ok, err)
	}
	late := ref(302)
	must(t, e.q.FileStored(e.ctx, late))
	shared, between := ref(303), ref(304)
	must(t, e.q.FileStored(e.ctx, shared))
	must(t, e.q.FileStored(e.ctx, between))
	save(at, "b", 44, ref(300), reused, late, shared, between)
	if ok, err := e.q.FileReused(e.ctx, between); !ok || err != nil {
		t.Fatalf("reuse between saves: %v, %v", ok, err)
	}
	other := e.submit(s)
	sender := e.start("c", "s1")
	if sender.Job != other.ID {
		t.Fatal("wrong sender")
	}
	// The other job replaces its own save at the same clock tick.
	save(sender, "c", 50)
	save(sender, "c", 51, shared)
	_, err := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: sender, Machine: "c", Session: "s1", Checkpoint: contract.FileCheckpoint{Generation: 52}, Sending: []contract.FileRef{payload(44)}})
	must(t, err)
	save(at, "b", 45, between)
	if ok, err := e.q.FileReused(e.ctx, late); !ok || err != nil {
		t.Fatalf("reuse after replacement: %v, %v", ok, err)
	}
	sweep()
	for _, r := range []contract.FileRef{ref(300), reused, late, shared, between, payload(43), payload(44), payload(45)} {
		if !e.blobs.have[r.SHA256] {
			t.Fatalf("swept a retained result, upload or save: %v", r)
		}
	}
	// Even after both saves move on, the shared file has normal retention.
	save(sender, "c", 52, payload(44))
	save(sender, "c", 53)
	// Only the live job naming these bytes as input keeps them past retention.
	input := spec("use")
	input.Files = contract.FileManifest{"weights": payload(44)}
	e.submit(input)
	must(t, e.complete("c", "s1", sender, false, contract.OutcomeHostFault, nil))
	save(at, "b", 46)
	sweep()
	if !e.blobs.have[between.SHA256] || !e.blobs.have[shared.SHA256] {
		t.Fatal("swept another sender's reuse or another job's save")
	}
	save(at, "b", 47)
	e.reopen() // a committed replacement loses its early sweep on restart
	sweep()
	if !e.blobs.have[payload(46).SHA256] || !e.blobs.have[payload(47).SHA256] {
		t.Fatal("restart shortened retention")
	}
	e.clock.Advance(DefaultFileRetention + time.Second)
	gone, err := e.q.CondemnFiles(e.ctx, e.clock.Now())
	must(t, err)
	if !slices.Contains(gone, ref(300)) || !slices.Contains(gone, payload(43)) ||
		slices.Contains(gone, payload(44)) || !slices.Contains(gone, payload(46)) || slices.Contains(gone, payload(47)) ||
		!slices.Contains(gone, between) || !slices.Contains(gone, shared) {
		t.Fatalf("after result retention: %v", gone)
	}
}
func TestHostStatusIncludesRetainedHistoryOnRequest(t *testing.T) {
	e := newEnv(t)
	e.submit(spec("first"))
	first := e.start("m1", "s")
	must(t, e.complete("m1", "s", first, true, contract.OutcomeAccepted, nil))
	_, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true})
	must(t, err)
	e.submit(spec("other"))
	other := e.start("m2", "s2")
	must(t, e.complete("m2", "s2", other, true, contract.OutcomeAccepted, nil))
	_, err = e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1"})
	must(t, err)
	e.submit(spec("current"))
	e.start("m1", "s")
	h := api.Handler(e.q, e.blobs, api.Options{Token: "fixture"})

	for _, query := range []string{"", "?detail=full"} {
		r := httptest.NewRequest(http.MethodGet, "/api/hosts/m1/maintenance"+query, nil)
		r.Header.Set("Authorization", "Bearer fixture")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var got struct {
			contract.HostState
			History []struct {
				Ref     contract.AttemptRef `json:"ref"`
				Outcome contract.Outcome    `json:"outcome"`
			} `json:"history"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != http.StatusOK || got.Machine != "m1" {
			t.Fatalf("host response: %d %s (%v)", w.Code, w.Body, err)
		}
		if query == "" {
			if got.History != nil {
				t.Fatalf("compact reply included history: %s", w.Body)
			}
			continue
		}
		if len(got.History) != 1 || got.History[0].Ref != first || got.History[0].Outcome != contract.OutcomeAccepted {
			t.Fatalf("expected one finished attempt for m1: %s", w.Body)
		}
	}
}

type finishDuringHostStatus struct {
	contract.Queue
	finish func()
}

func (q finishDuringHostStatus) HostState(ctx context.Context, machine string) (contract.HostState, error) {
	st, err := q.Queue.HostState(ctx, machine)
	q.finish()
	return st, err
}

func TestHostHistoryDoesNotAlsoListFinishedAttemptAsRunning(t *testing.T) {
	e := newEnv(t)
	e.submit(spec("job"))
	at := e.start("m1", "s")
	q := finishDuringHostStatus{e.q, func() {
		must(t, e.complete("m1", "s", at, true, contract.OutcomeAccepted, nil))
	}}
	h := api.Handler(q, e.blobs, api.Options{Token: "fixture"})
	r := httptest.NewRequest(http.MethodGet, "/api/hosts/m1/maintenance?detail=full", nil)
	r.Header.Set("Authorization", "Bearer fixture")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var got struct {
		contract.HostState
		History []contract.HostAttempt `json:"history"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != http.StatusOK {
		t.Fatalf("host response: %d %s (%v)", w.Code, w.Body, err)
	}
	if !slices.Contains(got.Running, at) || slices.ContainsFunc(got.History, func(a contract.HostAttempt) bool { return a.Ref == at }) {
		t.Fatalf("expected the attempt in the running snapshot only: %+v", got)
	}
}

func TestHealthLastSeenUsesQueueReceiptTime(t *testing.T) {
	e := newEnv(t)
	received := e.clock.Now()
	e.checkinAt(received.Add(time.Hour), "m1", "s1")
	e.clock.Advance(2 * time.Minute)
	h := api.Handler(e.q, e.blobs, api.Options{Token: "fixture"})
	req := httptest.NewRequest(http.MethodGet, "/api/health", nil)
	req.Header.Set("Authorization", "Bearer fixture")
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("HTTP %d: %s", res.Code, res.Body)
	}
	var report contract.HealthReport
	if err := json.Unmarshal(res.Body.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Machines) != 1 || !report.Machines[0].Down || !report.Machines[0].LastSeen.Equal(received) {
		t.Fatalf("want machine down and last seen at %s, got %+v", received, report.Machines)
	}
}

func TestSilentHealthAlertKeepsItsStartAfterQueueRestart(t *testing.T) {
	e := newEnv(t)
	e.checkin("m1", "s1")
	e.clock.Advance(time.Hour)
	e.reopen()
	opened := e.clock.Now()
	alerts := func() []contract.Alert {
		t.Helper()
		view, err := e.q.View(e.ctx)
		if err != nil {
			t.Fatal(err)
		}
		return slices.DeleteFunc(api.Alerts(view), func(a contract.Alert) bool {
			return a.Code != "machine_silent"
		})
	}
	if got := alerts(); len(got) != 0 {
		t.Fatalf("health flagged a silent worker before the restart grace period: %+v", got)
	}
	e.clock.Advance(machineLossGrace + time.Second)
	first := alerts()
	e.clock.Advance(time.Minute)
	second := alerts()
	if len(first) != 1 || len(second) != 1 || !first[0].Since.Equal(opened) ||
		!second[0].Since.Equal(first[0].Since) || second[0].Text != first[0].Text {
		t.Fatalf("one continuing outage should have a fixed start at %s: %+v, %+v", opened, first, second)
	}
	e.checkin("m1", "s1")
	if got := alerts(); len(got) != 0 {
		t.Fatalf("worker check-in did not clear the outage: %+v", got)
	}
}

func TestLegacyCheckinAndStatusUseQueueReceiptTime(t *testing.T) {
	e := newEnv(t)
	h := api.Handler(e.q, e.blobs, api.Options{Token: "fixture"})
	req := httptest.NewRequest(http.MethodPost, "/api/workers/checkin", strings.NewReader(
		`{"machine":"legacy","session":"worker","inventory":{"LogicalCPUs":4},"sample":{"FreeCPUs":4}}`))
	req.Header.Set("Authorization", "Bearer fixture")
	req.Header.Set(contract.WorkerProtocolHeader, contract.WorkerProtocol)
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("older worker check-in HTTP %d: %s", res.Code, res.Body)
	}

	read := func(path string, want time.Time) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer fixture")
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		var doc struct {
			Machines []struct {
				ID       string    `json:"id"`
				LastSeen time.Time `json:"last_seen"`
			} `json:"machines"`
		}
		if err := json.Unmarshal(res.Body.Bytes(), &doc); res.Code != http.StatusOK || err != nil ||
			len(doc.Machines) != 1 || doc.Machines[0].ID != "legacy" || !doc.Machines[0].LastSeen.Equal(want) {
			t.Fatalf("%s HTTP %d: want last_seen %s, got %s (%v)", path, res.Code, want, res.Body, err)
		}
	}
	read("/api/status?sections=machines", e.clock.Now())
	read("/api/health", e.clock.Now())
	e.reopen()
	h = api.Handler(e.q, e.blobs, api.Options{Token: "fixture"})
	read("/api/status?sections=machines", time.Time{})
	read("/api/health", time.Time{})
}

func optInTranslationSpec() contract.Spec {
	s := spec("python", "evaluate.py")
	s.Needs = contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"metal"}}, Translate: "cuda"}
	s.Environment = contract.Environment{Python: "3.12", LockFile: "requirements.txt", Files: map[string][]byte{
		"requirements.txt": []byte("torch==2.9.1\n"),
	}}
	return s
}

func TestSubmitOptInTranslation(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Variants, e.cfg.Planner = buildenv.Variants, pour.New()
	e.reopen()
	s := optInTranslationSpec()
	refuse := func(s contract.Spec, what string) {
		t.Helper()
		if j, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s}); j.ID != "" || err == nil || !strings.Contains(err.Error(), what) {
			t.Fatalf("wanted %q, got job %q and %v", what, j.ID, err)
		}
	}
	production := s
	production.Priority = "production" // the legacy class alias
	refuse(production, "production jobs")
	private := s
	private.Advanced = &contract.Advanced{WorkerData: contract.WorkerDataEphemeral}
	refuse(private, "private or customer data")
	_, err := e.q.SetPolicy(e.ctx, []byte("version: 1\nprojects:\n  restricted: {stored_on: [mac]}\n"), 0)
	must(t, err)
	restricted := s
	restricted.Project = "restricted"
	refuse(restricted, "data residency rules")

	mac := inventory
	mac.Kind = contract.MachineKind{OS: "darwin", Arch: "arm64", Platforms: []string{"cpu", "metal"}}
	mac.Forms = []string{contract.FormGPU}
	e.checkinInventory(e.clock.Now(), "mac", "session", mac)
	refuse(s, "update the Mac worker")
	mac.Forms = append(mac.Forms, contract.FormCUDAOnMetal)
	mac.FormVersion = "test-shim"
	e.checkinInventory(e.clock.Now(), "mac", "session", mac)
	variants := func(id string) []contract.Variant {
		e.q.mu.RLock()
		defer e.q.mu.RUnlock()
		return e.q.variants[id]
	}
	j := e.submit(s)
	v := variants(j.ID)
	if len(v) != 1 || v[0].Form == nil || v[0].Form.Kind != contract.FormCUDAOnMetal || v[0].Form.Check || v[0].Environment.Retarget {
		t.Fatalf("expected a single explicitly translated route with the authored lock, got %+v", v)
	}
	s.Needs.Translate = ""
	written := e.submit(s)
	if v := variants(written.ID); len(v) != 1 || v[0].Form != nil {
		t.Fatalf("ordinary Metal job acquired a translation: %+v", v)
	}
}

func TestNamingThePlatformKeepsTheOptInKey(t *testing.T) {
	e := newEnv(t)
	e.cfg.Variants, e.cfg.Planner = buildenv.Variants, pour.New()
	e.reopen()
	mac := inventory
	mac.Kind = contract.MachineKind{OS: "darwin", Arch: "arm64", Platforms: []string{"cpu", "metal"}}
	mac.Forms, mac.FormVersion = []string{contract.FormCUDAOnMetal}, "fixture"
	e.checkinInventory(e.clock.Now(), "mac", "session", mac)
	s := optInTranslationSpec()
	s.SubmissionKey = "same"
	first := e.submit(s)
	s.OnlyPlatform = true
	if again := e.submit(s); again.ID != first.ID {
		t.Fatalf("first job %s, named-platform job %s", first.ID, again.ID)
	}
}

func TestOptInTranslationRechecksResidency(t *testing.T) {
	for _, timing := range []string{"before placement", "before delivery"} {
		t.Run(timing, func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Variants, e.cfg.Planner = buildenv.Variants, pour.New()
			e.reopen()
			s := optInTranslationSpec()
			variants, err := buildenv.Variants(s, nil)
			must(t, err)
			mac := inventory
			mac.Kind = contract.MachineKind{OS: "darwin", Arch: "arm64", Platforms: []string{"cpu", "metal"}, MemoryLayout: "unified"}
			mac.Devices = []contract.Device{{ID: "metal:0", Platform: "metal", MemoryBytes: mac.RAMBytes, Unified: true}}
			mac.Forms, mac.FormVersion = []string{contract.FormCUDAOnMetal}, "test-shim"
			checkin := func() *contract.Directive {
				reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "mac", Session: "session", Inventory: &mac,
					Ready: []string{variants[0].Environment.Key}, Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8,
						Pools: []contract.Pool{{Name: "ram", CapacityBytes: mac.RAMBytes, FreeBytes: 30 << 30}}}})
				must(t, err)
				return find(reply, contract.ActStart)
			}
			checkin()
			restrict := func() {
				_, err := e.q.SetPolicy(e.ctx, []byte("version: 1\nprojects: {p: {stored_on: []}}\n"), 0)
				must(t, err)
			}
			var j contract.Job
			if timing == "before placement" {
				func() {
					e.q.planMu.Lock()
					defer e.q.planMu.Unlock()
					j = e.submit(s)
					restrict()
				}()
				e.tick()
				if got := e.job(j.ID); got.Attempt != 0 {
					t.Errorf("restricted job got grant %d", got.Attempt)
				}
			} else {
				j = e.submit(s)
				e.tick()
				if got := e.job(j.ID); got.Attempt != 1 {
					t.Fatalf("test needs a grant before the policy changes, got %d (%s)", got.Attempt, got.Reason)
				}
				restrict()
			}
			if d := checkin(); d != nil {
				t.Fatalf("restricted job received launch %v", d.Ref)
			}
			e.tick()
			if got := e.job(j.ID); got.State != contract.StateQueued || !strings.Contains(got.Reason, "data residency rules") {
				t.Fatalf("expected a residency hold, got %s: %s", got.State, got.Reason)
			}
			_, err = e.q.SetPolicy(e.ctx, []byte(DefaultPolicy), 1)
			must(t, err)
			e.tick()
			if d := checkin(); d == nil || d.Ref.Job != j.ID || d.Launch.Variant.Form == nil || d.Launch.Variant.Form.Kind != contract.FormCUDAOnMetal {
				t.Fatalf("expected a translated launch after lifting the restriction, got %+v", d)
			}
		})
	}
}

func TestDarwinStorageFailureWithdrawsStartOffers(t *testing.T) {
	for _, resend := range []bool{false, true} {
		t.Run(fmt.Sprint("resend=", resend), func(t *testing.T) {
			e := darwinEnv(t)
			inv := inventory
			inv.Kind.OS, inv.Kind.Arch = "darwin", "arm64"
			inv.DarwinJobSlots = 2
			check := func() *contract.Directive {
				t.Helper()
				reply, err := e.q.Checkin(e.ctx, contract.Checkin{
					Machine: "mac", Session: "session", Ledger: "ledger", LedgerComplete: true, Inventory: &inv,
					Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8,
						Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}},
				})
				must(t, err)
				return find(reply, contract.ActStart)
			}
			check()
			j := e.submit(spec("plain Mac job"))
			e.tick()
			ref := contract.AttemptRef{Job: j.ID, Attempt: 1}
			if resend {
				if start := check(); start == nil || start.Ref != ref {
					t.Fatalf("missing original offer: %+v", start)
				}
			}
			if !custodyHeld(e, ref) {
				t.Fatal("missing grant before storage failed")
			}
			inv.DarwinPlainJobFailure = "unsafe worker storage"
			if start := check(); start != nil {
				t.Fatalf("offered a job after the worker reported unsafe storage: %+v", start)
			}
			if custodyHeld(e, ref) {
				t.Fatal("complete worker ledger still holds the withdrawn grant")
			}
		})
	}
}
