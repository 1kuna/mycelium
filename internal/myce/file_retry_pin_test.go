package myce

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

func retryPinFixture(t *testing.T) (*Queue, *fakeClock, Client, *Job, FileRef, FileRef) {
	t.Helper()
	q, clock, c := retentionFixture(t)
	if err := q.ConfigureFileRetention(DefaultFileRetention); err != nil {
		t.Fatal(err)
	}
	_, input := retentionUpload(t, c, "frozen retry request")
	_, output := retentionUpload(t, c, "accepted stage output")
	for _, ref := range []FileRef{input, output} {
		if err := os.Chtimes(q.files.blob(ref), clock.Now(), clock.Now()); err != nil {
			t.Fatal(err)
		}
	}
	s := spec("experiment")
	s.Project = "owner"
	s.Files = FileManifest{"request.json": input}
	s.Outputs = map[string]string{"out": "result.txt"}
	j := submit(t, q, s)
	if err := q.update(func() error {
		j := q.touchJob(j.ID)
		j.State, j.Attempt, j.ReleaseConfirmed = "succeeded", 1, true
		finished := clock.Now()
		j.FinishedAt = &finished
		j.OutputRefs = FileManifest{"out": output}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return q, clock, c, j, input, output
}

func TestFileRetryPinCustodyTransfer(t *testing.T) {
	q, clock, c, source, request, output := retryPinFixture(t)
	ctx := context.Background()
	clock.Advance(DefaultFileRetention - time.Hour)
	req := FileRetryPinRequest{Project: "owner", Key: "retry", ExpiresAt: clock.Now().Add(4 * time.Hour), Sources: map[string][]FileRef{source.ID: {request, output}}}
	var pin FileRetryPinStatus
	if err := c.Call(ctx, http.MethodPost, "/api/files/pins", req, &pin); err != nil || pin.FileCount != 2 || pin.State != "active" {
		t.Fatalf("create pin = %+v, %v", pin, err)
	}
	if err := q.ConfigureFileStore(t.TempDir(), 1<<20, true); err == nil {
		t.Fatal("store root switched while the pin held its bytes")
	}
	// The old queue's ordinary reading of these rows must keep the bytes and
	// treat the receipt as settled (no payload of its own).
	type legacyClaim struct {
		Project   string
		File      FileRef
		SettledAt time.Time `json:"settled_at"`
	}
	digest := submissionDigest(req.Project, req.Key)
	var old legacyClaim
	if err := json.Unmarshal(durableQueueRecord(t, q.db, inputClaimRowPrefix+retryPinReceiptID(digest)), &old); err != nil || old.SettledAt.IsZero() || old.Project != "" {
		t.Fatalf("legacy receipt = %+v, %v", old, err)
	}
	for _, ref := range []FileRef{request, output} {
		old = legacyClaim{}
		data := durableQueueRecord(t, q.db, inputClaimRowPrefix+retryPinKeeperID(pin.ID, ref.SHA256))
		if err := json.Unmarshal(data, &old); err != nil || !old.SettledAt.IsZero() || old.Project != "" || old.File != ref {
			t.Fatalf("legacy keeper = %+v, %v", old, err)
		}
	}
	var replay FileRetryPinStatus
	slices.Reverse(req.Sources[source.ID])
	if err := c.Call(ctx, http.MethodPost, "/api/files/pins", req, &replay); err != nil || replay != pin {
		t.Fatalf("key replay = %+v, %v", replay, err)
	}
	conflict := req
	conflict.ExpiresAt = req.ExpiresAt.Add(time.Minute)
	releaseCode(t, c.Call(ctx, http.MethodPost, "/api/files/pins", conflict, nil), "retry_pin_key_conflict")

	dbPath, root, storeRoot := strings.TrimSuffix(q.lock.Name(), ".lock"), q.root, q.files.root
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q, err := Open(dbPath, root, clock, WithFileStore(storeRoot, 1<<20, true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	api := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer api.Close()
	c = Client{URL: api.URL, Token: "test"}
	clock.Advance(time.Hour)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	if !job(t, q, source.ID).FilesExpired {
		t.Fatal("pin changed the ordinary retention deadline")
	}
	holdings, err := q.ProjectFileHoldings(ctx, req.Project)
	total := uint64(request.SizeBytes + output.SizeBytes)
	if err != nil || holdings.RetainedBytes != total || holdings.StoredBytes != total ||
		holdings.ByKind[retryPinHolderKind].RetainedBytes != total || len(holdings.Files) != 2 {
		t.Fatalf("post-retention holdings = %+v, %v", holdings, err)
	}
	for _, file := range holdings.Files {
		if len(file.Holders) != 1 || file.Holders[0].Kind != retryPinHolderKind || file.Holders[0].Name != pin.ID {
			t.Fatalf("expected individual pin holder: %+v", file)
		}
	}
	if status := q.fileStoreStatus(ctx); status.HeldPublishedBytes != total || status.ReclaimableBytes != 0 || !slices.Equal(status.RetryPins, []FileRetryPinStatus{pin}) {
		t.Fatalf("post-retention status = %+v", status)
	}
	if bytes := projectUsage(t, q, req.Project).RetainedBytes; bytes != total {
		t.Fatalf("project status retained %d, want %d", bytes, total)
	}

	s := pieceConsumer(source.Spec, source.ID, "")
	s.Files = FileManifest{"request.json": request}
	s.SubmissionKey = "retry-graph"
	if _, err := q.Submit(s); !isResultExpired(err) {
		t.Fatalf("un-pinned after unexpectedly accepted: %v", err)
	}
	s.RetryPin = pin.ID
	if r, err := q.Resolve(ResolveRequest{Spec: s}); err != nil || r.Hold != nil && r.Hold.Kind == "dependency" {
		t.Fatalf("resolve lost pinned binding: %+v, %v", r.Hold, err)
	}
	bad := s
	bad.After = &PieceDependency{Job: source.ID, Outputs: map[string]string{"result.txt": "wrong"}}
	if _, err := q.Submit(bad); err == nil {
		t.Fatal("invalid binding accepted")
	}
	path := "/api/files/pins/" + pin.ID + "?project=owner"
	if err := c.Call(ctx, http.MethodGet, path, nil, &replay); err != nil || replay != pin {
		t.Fatalf("resolve or failed binding consumed pin: %+v, %v", replay, err)
	}

	retry, err := q.Submit(s)
	if err != nil {
		t.Fatal(err)
	}
	if !dependencyReady(retry) || retry.Dependency.Execution != (Execution{ID: source.ID, Attempt: 1}) ||
		retry.Dependency.Files["input"] != output || retry.Spec.Files["request.json"] != request {
		t.Fatalf("retry lacks exact after/by-ref binding: %+v", retry.Dependency)
	}
	if err := c.Call(ctx, http.MethodGet, path, nil, &replay); err != nil || replay.State != "transferred" || replay.FileCount != 0 {
		t.Fatalf("transferred pin = %+v, %v", replay, err)
	}
	if got := submit(t, q, s); got.ID != retry.ID || !got.SubmissionReused {
		t.Fatalf("submission retry did not replay accepted graph: %+v", got)
	}
	clock.Advance(3 * time.Hour)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	for _, ref := range []FileRef{request, output} {
		if _, err := os.Stat(q.files.blob(ref)); err != nil {
			t.Fatalf("open graph lost bytes after pin deadline: %v", err)
		}
	}
	if err := q.Cancel(retry.ID); err != nil {
		t.Fatal(err)
	}
	holdings, err = q.ProjectFileHoldings(ctx, req.Project)
	if err != nil || holdings.ByKind[retryPinHolderKind].RetainedBytes != 0 || holdings.RetainedBytes != total {
		t.Fatalf("terminal retry should have only ordinary job retention: %+v, %v", holdings, err)
	}
	clock.Advance(DefaultFileRetention)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	for _, ref := range []FileRef{request, output} {
		if _, err := os.Stat(q.files.blob(ref)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("payload survived terminal graph retention: %v", err)
		}
	}
}

func TestFileRetryPinReleaseAndExpiry(t *testing.T) {
	q, clock, c, source, request, output := retryPinFixture(t)
	ctx := context.Background()
	clock.Advance(DefaultFileRetention - time.Hour)
	req := FileRetryPinRequest{Project: "owner", Key: "explicit", ExpiresAt: clock.Now().Add(3 * time.Hour), Sources: map[string][]FileRef{source.ID: {request}}}
	tooLong := req
	tooLong.ExpiresAt = clock.Now().Add(DefaultFileRetention + time.Nanosecond)
	_, err := q.CreateFileRetryPin(ctx, tooLong)
	releaseCode(t, err, "retry_pin_invalid")
	foreign := req
	foreign.Project = "other"
	_, err = q.CreateFileRetryPin(ctx, foreign)
	releaseCode(t, err, "retry_pin_invalid")
	setQuotaPolicy(t, q, req.Project, ProjectPolicy{MaxRetainedFileBytes: 1})
	_, err = q.CreateFileRetryPin(ctx, req)
	assertQuotaRefusal(t, err, "max_retained_file_bytes=1")
	setQuotaPolicy(t, q, req.Project, ProjectPolicy{})
	early, err := q.CreateFileRetryPin(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	exp, err := q.CreateFileRetryPin(ctx, FileRetryPinRequest{Project: req.Project, Key: "expiry", ExpiresAt: req.ExpiresAt, Sources: map[string][]FileRef{source.ID: {output}}})
	if err != nil {
		t.Fatal(err)
	}
	if got := projectUsage(t, q, req.Project).RetainedBytes; got != uint64(request.SizeBytes+output.SizeBytes) {
		t.Fatalf("duplicate job and pin digest charges: %d", got)
	}
	clock.Advance(time.Hour)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	path := "/api/files/pins/" + early.ID
	releaseCode(t, c.Call(ctx, http.MethodDelete, path+"?project=other", nil, nil), "retry_pin_unavailable")
	unauthed := Client{URL: c.URL}
	var httpErr *HTTPError
	if err := unauthed.Call(ctx, http.MethodDelete, path+"?project=owner", nil, nil); !errors.As(err, &httpErr) || httpErr.Status != http.StatusUnauthorized {
		t.Fatalf("release without installed authority = %v", err)
	}
	for range 2 {
		var got FileRetryPinStatus
		if err := c.Call(ctx, http.MethodDelete, path+"?project=owner", nil, &got); err != nil || got.State != "released" || got.FileCount != 0 {
			t.Fatalf("early release/replay = %+v, %v", got, err)
		}
	}
	if got, err := q.CreateFileRetryPin(ctx, req); err != nil || got.ID != early.ID || got.State != "released" {
		t.Fatalf("late create replay resurrected release: %+v, %v", got, err)
	}
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(q.files.blob(request)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("early-released request still present: %v", err)
	}
	if _, err := os.Stat(q.files.blob(output)); err != nil {
		t.Fatalf("other pin lost its output: %v", err)
	}
	clock.Advance(2 * time.Hour)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(q.files.blob(output)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expired pin still protects output: %v", err)
	}
	_, err = q.FileRetryPin(ctx, req.Project, exp.ID)
	releaseCode(t, err, "retry_pin_unavailable")
	_, err = q.CreateFileRetryPin(ctx, req)
	releaseCode(t, err, "retry_pin_unavailable")
	if len(q.s.FileInputClaims) != 0 {
		t.Fatal("expired pin rows remain after collection")
	}
}

func TestFileRetryPinWarmPieceAndPartialTransfer(t *testing.T) {
	q, clock, m, s := warmFixture(t)
	s.Resumable = false
	if err := q.ConfigureFileRetention(DefaultFileRetention); err != nil {
		t.Fatal(err)
	}
	producer := submit(t, q, s)
	run := warmStart(t, q, m, producer.ID)
	a := warmSuccessOutput(t, q, run, warmNext(t, q, run, "a"), "out")
	b := warmSuccessOutput(t, q, run, warmNext(t, q, run, "b"), "out")
	warmSuccessOutput(t, q, run, warmNext(t, q, run, "c"), "out")
	if err := q.Complete(result(run, true)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(DefaultFileRetention - time.Hour)
	ctx := t.Context()
	req := FileRetryPinRequest{Project: s.Project, Key: "warm-retry", ExpiresAt: clock.Now().Add(2 * time.Hour), Sources: map[string][]FileRef{producer.ID: {a, b}}}
	pin, err := q.CreateFileRetryPin(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Hour)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	if !job(t, q, producer.ID).FilesExpired {
		t.Fatal("expected the producer's ordinary file expiry")
	}
	retry := warmDependentSpec(producer.ID, "a")
	retry.RetryPin = pin.ID
	accepted := submit(t, q, retry)
	binding := accepted.FanOut.Warm.Dependencies["a"]
	if binding == nil || binding.ReadyAt == nil || binding.Execution != (Execution{ID: producer.ID, Attempt: run.Attempt}) || binding.Files["segments.json"] != a {
		t.Fatalf("expired warm piece lost exact binding: %+v", binding)
	}
	if got, err := q.FileRetryPin(ctx, req.Project, pin.ID); err != nil || got.State != "active" || got.FileCount != 1 {
		t.Fatalf("partial transfer lost remaining custody: %+v, %v", got, err)
	}
	next := spec("experiment")
	next.Files = FileManifest{"prior.json": b}
	next.RetryPin = pin.ID
	submit(t, q, next)
	if got, err := q.FileRetryPin(ctx, req.Project, pin.ID); err != nil || got.State != "transferred" || got.FileCount != 0 {
		t.Fatalf("last transfer did not settle pin: %+v, %v", got, err)
	}
}

func TestFileRetryPinSourceExpiryDuringVerification(t *testing.T) {
	q, clock, _, source, _, output := retryPinFixture(t)
	clock.Advance(DefaultFileRetention - time.Minute)
	req := FileRetryPinRequest{Project: source.Spec.Project, Key: "near-expiry", ExpiresAt: clock.Now().Add(time.Hour), Sources: map[string][]FileRef{source.ID: {output}}}
	entered, unblock := gateSubmitVerification(t, q, nil)
	defer unblock()
	done := make(chan error, 1)
	go func() {
		_, err := q.CreateFileRetryPin(t.Context(), req)
		done <- err
	}()
	submitVerificationWait(t, "pin verification", entered)
	clock.Advance(time.Minute)
	submitVerificationProgress(t, "expiry while pin verification is blocked", q.Tick)
	unblock()
	if err := submitVerificationWait(t, "pin refusal", done); !isResultExpired(err) {
		t.Fatalf("stale verification created custody after source expiry: %v", err)
	}
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(q.files.blob(output)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused pin kept bytes: %v", err)
	}
}

func TestFileRetryPinReleaseDuringSubmitVerification(t *testing.T) {
	q, clock, _, source, _, output := retryPinFixture(t)
	ctx := t.Context()
	req := FileRetryPinRequest{Project: source.Spec.Project, Key: "racing-release", ExpiresAt: clock.Now().Add(time.Hour), Sources: map[string][]FileRef{source.ID: {output}}}
	pin, err := q.CreateFileRetryPin(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	s := spec("experiment")
	s.Project, s.SubmissionKey, s.RetryPin = req.Project, "racing-submission", pin.ID
	s.Files = FileManifest{"prior.json": output}
	entered, unblock := gateSubmitVerification(t, q, nil)
	defer unblock()
	done := startSubmitVerification(q, ctx, s)
	submitVerificationWait(t, "retry verification", entered)
	submitVerificationProgress(t, "release while retry verification is blocked", func() error {
		_, err := q.ReleaseFileRetryPin(ctx, req.Project, pin.ID)
		return err
	})
	unblock()
	releaseCode(t, submitVerificationWait(t, "released pin submission", done).err, "retry_pin_unavailable")
	if len(q.s.Jobs) != 1 || len(q.s.Submissions) != 0 {
		t.Fatal("refused retry left a job or submission receipt")
	}
}
