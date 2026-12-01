//go:build queuecore

package myce

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	core "mycelium/internal/queue"
)

func TestQueueCoreReopensLegacyRowsAndWritesLiveIndex(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	path := filepath.Join(root, "queue.db")
	clock := &fakeClock{now: time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)}
	legacy, err := Open(path, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	req := spec("experiment")
	req.SubmissionKey = "kept"
	giveUp := clock.Now().Add(time.Minute)
	req.GiveUpAt = &giveUp
	live, err := legacy.Submit(req)
	if err != nil {
		legacy.Close()
		t.Fatal(err)
	}
	legacy.Close()

	db, err := openQueueSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	store := core.NewStore(db, db, nil)
	var pageBytes int
	if err := db.QueryRow("PRAGMA page_size").Scan(&pageBytes); err != nil {
		t.Fatal(err)
	}
	schema := coreTestSchema(t, db)
	finished := clock.Now()
	settled := &Job{
		ID: "old-settled", State: "succeeded", FinishedAt: &finished, Attempt: 1, ReleaseConfirmed: true,
		OutputFiles: map[string]string{"artifact": strings.Repeat("x", pageBytes*2)},
	}
	pending := &Job{
		ID: "old-pending", State: "succeeded", FinishedAt: &finished, Attempt: 1, ReleaseConfirmed: true,
		Completion: &CompletionState{WebhookTarget: "receiver"},
		Copies:     []Copy{{Machine: "worker", Session: "session", Attempt: 1, ReleaseConfirmed: true}},
	}
	pending.Copies = append(pending.Copies, make([]Copy, pageBytes/10)...)
	for i := range pending.Copies {
		pending.Copies[i].ReleaseConfirmed = true
	}
	for _, j := range []*Job{settled, pending} {
		encoded, err := json.Marshal(j)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := core.WriteRecord("jobs/"+j.ID, slimJobRecord(encoded), pageBytes)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Commit(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	// The fallback must accept both compact records and detached large fields.
	initial, err := loadCoreRecords(ctx, db, store, root, pageBytes)
	if err != nil {
		t.Fatal(err)
	}
	if initial[coreJobKey(live.ID)] == nil || initial[coreJobKey(pending.ID)] == nil || initial[coreJobKey(settled.ID)] != nil {
		t.Fatal("legacy scan did not retain exactly the outstanding jobs")
	}
	assertCoreIndex(t, store, []string{live.ID, pending.ID})
	read, err := store.ReadRecord(ctx, "jobs/"+settled.ID)
	if err != nil {
		t.Fatal(err)
	}
	history, err := decodeCoreJob(read)
	if err != nil || history.OutputFiles["artifact"] != settled.OutputFiles["artifact"] {
		t.Fatalf("cold split record lost its output, error %v", err)
	}

	fail := errors.New("forced commit failure")
	writer := core.New(core.Config[coreRecord]{
		Store: core.NewStore(db, db, func(context.Context, []core.Statement) error { return fail }),
		Codec: coreCodec(pageBytes, true), Clock: clock, Initial: initial,
	})
	deliver := func(tx *core.Tx[coreRecord]) error {
		tx.Edit(coreJobKey(pending.ID)).job.Completion.DeliveredAt = &finished
		return nil
	}
	err = writer.Write(ctx, deliver)
	before, _ := writer.View().Get(coreJobKey(pending.ID))
	writer.Close()
	if !errors.Is(err, fail) || before == nil || before.job.Completion.DeliveredAt != nil {
		t.Fatalf("failed group published terminal edit, error %v", err)
	}
	assertCoreIndex(t, store, []string{live.ID, pending.ID})

	writer = core.New(core.Config[coreRecord]{Store: store, Codec: coreCodec(pageBytes, true), Clock: clock, Initial: initial})
	err = writer.Write(ctx, deliver)
	after, _ := writer.View().Get(coreJobKey(pending.ID))
	writer.Close()
	if err != nil || after != nil {
		t.Fatalf("settled row stayed live, error %v", err)
	}
	assertCoreIndex(t, store, []string{live.ID})
	read, err = store.ReadRecord(ctx, "jobs/"+pending.ID)
	if err != nil {
		t.Fatal(err)
	}
	history, err = decodeCoreJob(read)
	if err != nil || history.Completion.DeliveredAt == nil {
		t.Fatalf("committed terminal fact missing from history, error %v", err)
	}
	if after := coreTestSchema(t, db); !slices.Equal(schema, after) {
		t.Fatal("opening and writing the new core changed sqlite_schema")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Exercise the actual legacy queue decoder and write path before the
	// wider release gate runs the separate previous-release binary.
	legacy, err = Open(path, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := legacy.Submit(req)
	if err != nil || replayed.ID != live.ID {
		legacy.Close()
		t.Fatalf("legacy queue did not replay its key, error %v", err)
	}
	assertCoreIndex(t, core.NewStore(legacy.db, legacy.db, nil), nil)
	legacy.Close()

	db, err = openQueueSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store = core.NewStore(db, db, nil)
	initial, err = loadCoreRecords(ctx, db, store, root, pageBytes)
	if err != nil {
		t.Fatal(err)
	}
	assertCoreIndex(t, store, []string{live.ID})
	clock.Advance(time.Minute)
	writer = core.New(core.Config[coreRecord]{Store: store, Codec: coreCodec(pageBytes, true), Clock: clock, Initial: initial})
	defer writer.Close()
	if err := writer.Write(ctx, func(tx *coreTx) error {
		job, err := coreJobInTx(tx, live.ID)
		if err == nil && (job == nil || job.State != "failed" || job.FinishedAt == nil || !job.FinishedAt.Equal(giveUp)) {
			t.Errorf("first request after restart did not see the due give-up transition: %+v", job)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func assertCoreIndex(t *testing.T, store *core.Store, want []string) {
	t.Helper()
	data, err := store.ReadRecord(context.Background(), "state")
	if err != nil {
		t.Fatal(err)
	}
	var wire struct {
		LiveJobs *[]string `json:"live_jobs"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		t.Fatal(err)
	}
	if want == nil {
		if wire.LiveJobs != nil {
			t.Fatalf("legacy rewrite retained the index: %v", *wire.LiveJobs)
		}
		return
	}
	if wire.LiveJobs == nil || !slices.Equal(*wire.LiveJobs, want) {
		t.Fatalf("queue live index = %s, want %v", data, want)
	}
}

func coreTestSchema(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query("SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY name")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var schema []string
	for rows.Next() {
		var statement string
		if err := rows.Scan(&statement); err != nil {
			t.Fatal(err)
		}
		schema = append(schema, statement)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return schema
}

func TestQueueCoreReceiptAndWebhookRetryAreDurable(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	db, err := openQueueSQLite(filepath.Join(root, "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store := core.NewStore(db, db, nil)
	clock := &fakeClock{now: time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)}
	const pageBytes = 4096
	open := func() *core.Queue[coreRecord] {
		t.Helper()
		initial, err := loadCoreRecords(ctx, db, store, root, pageBytes)
		if err != nil {
			t.Fatal(err)
		}
		writer := core.New(core.Config[coreRecord]{Store: store, Codec: coreCodec(pageBytes, true), Clock: clock, Initial: initial})
		t.Cleanup(writer.Close)
		return writer
	}
	writer := open()
	req := spec("experiment")
	req.SubmissionKey = "same-request"
	fingerprint, err := submissionFingerprint(req)
	if err != nil {
		t.Fatal(err)
	}
	targets := map[string]map[string]string{req.Project: {"receiver": "https://example.test/mycelium"}}
	job := &Job{ID: "job", State: "queued", Spec: req, Completion: &CompletionState{WebhookTarget: "receiver"}}
	submit := func(id string) (*Job, error) {
		var answer *Job
		err := writer.Write(ctx, func(tx *coreTx) error {
			var err error
			answer, err = replayCoreSubmission(tx, req, fingerprint, "receiver", id)
			if err != nil || answer != nil {
				return err
			}
			return putCoreSubmission(tx, job, fingerprint)
		})
		return answer, err
	}
	if answer, err := submit(job.ID); err != nil || answer != nil {
		t.Fatalf("first submission: got %v, error %v", answer, err)
	}
	if answer, err := submit("another-id"); err != nil || answer == nil || !answer.SubmissionReused || answer.ID != job.ID {
		t.Fatalf("key replay: got %v, error %v", answer, err)
	}
	if err := writer.Write(ctx, func(tx *coreTx) error {
		j, err := editCoreJob(tx, job.ID)
		if err != nil {
			return err
		}
		now := tx.Now()
		j.State, j.FinishedAt = "succeeded", &now
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	claim, err := claimCoreWebhook(ctx, writer, targets, job.ID)
	if err != nil || claim.event.ID != "job-completion/"+job.ID || claim.target == "" {
		t.Fatalf("first webhook claim: got %+v, error %v", claim, err)
	}
	// A failed delivery records its own retry time. Replayed acknowledgments
	// from the failed delivery cannot acknowledge a newer delivery.
	if err := finishCoreWebhook(ctx, writer, claim, false); err != nil {
		t.Fatal(err)
	}
	if err := finishCoreWebhook(ctx, writer, claim, true); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	writer = open()
	if premature, err := claimCoreWebhook(ctx, writer, targets, job.ID); err != nil || premature.target != "" {
		t.Fatalf("retry was due too early: got %+v, error %v", premature, err)
	}
	clock.Advance(5 * time.Second)
	retry, err := claimCoreWebhook(ctx, writer, targets, job.ID)
	if err != nil || retry.event.ID != claim.event.ID || retry.attempt != 1 || retry.target == "" {
		t.Fatalf("post-restart retry: got %+v, error %v", retry, err)
	}
	if err := finishCoreWebhook(ctx, writer, retry, true); err != nil {
		t.Fatal(err)
	}
	if view, _ := writer.View().Get(coreJobKey(job.ID)); view != nil {
		t.Fatal("delivered job remained live")
	}
	if answer, err := submit("another-id"); err != nil || answer == nil || !answer.SubmissionReused || answer.ID != job.ID || answer.Completion.DeliveredAt == nil {
		t.Fatalf("key replay after delivery: got %v, error %v", answer, err)
	}
}

func TestQueueCorePlacementUsesCommittedContactAndExactAttempt(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	path := filepath.Join(root, "queue.db")
	clock := &fakeClock{now: time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)}
	planning := corePlanningConfig{nasAvailable: true}
	runtime, err := openCoreRuntime(ctx, path, root, clock, planning, nil, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	if duplicate, err := openCoreRuntime(ctx, path, root, clock, planning, nil, nil, true); err == nil {
		_ = duplicate.Close()
		t.Fatal("another writer opened the active database")
	}
	writer := runtime.writer
	m := cpuBackfillMachine("worker", 32)
	c, err := prepareCoreContact(keyedFixtureCheckin(Checkin{Machine: m}), clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	req := spec("experiment")
	req.Resumable = false
	req.Needs = ResourceNeeds{CPUCores: 1, HostMemoryGB: 1, Platform: Platform{Required: []string{"cpu"}}}
	if err := writer.Write(ctx, func(tx *coreTx) error {
		for _, id := range []string{"one", "two", "three"} {
			j := &Job{ID: id, Queued: tx.Now(), State: "queued", Spec: req}
			j.preparePlanningIdentities()
			if err := putCoreSubmission(tx, j, ""); err != nil {
				return err
			}
		}
		return acceptCoreContact(tx, c, LossAfter, LossAfter, true)
	}); err != nil {
		t.Fatal(err)
	}

	timeout, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	plan, err := writer.WaitForPlan(timeout, m.ID, writer.View().Sequence())
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.StartsFor(m.ID)) != 3 {
		t.Fatalf("committed idle worker did not get three starts: %+v", plan.Decision)
	}
	c.period = time.Second
	reply, err := checkinCore(timeout, writer, coreCheckinConfig{clock: clock, checkpointRoot: root, corePlanningConfig: planning}, c)
	if err != nil {
		t.Fatal(err)
	}
	if len(reply.Attempts) != 3 {
		t.Fatalf("check-in offered %d of three fitting jobs", len(reply.Attempts))
	}
	if _, err := workerAttemptReply(c, reply); err != nil {
		t.Fatal(err)
	}
	first := result(reply.Attempts[0].Job, true)
	stale := first
	stale.Attempt--
	if err := writer.Write(ctx, func(tx *coreTx) error { return markCoreStarted(tx, stale) }); !errors.Is(err, ErrStale) {
		t.Fatalf("wrong attempt start got %v", err)
	}
	stale = first
	stale.Session = "superseded"
	if err := writer.Write(ctx, func(tx *coreTx) error { return markCoreStarted(tx, stale) }); !errors.Is(err, ErrStale) {
		t.Fatalf("wrong session start got %v", err)
	}
	pinned := writer.View()
	clock.Advance(time.Second)
	startedAt := clock.Now()
	if err := writer.Write(ctx, func(tx *coreTx) error { return markCoreStarted(tx, first) }); err != nil {
		t.Fatal(err)
	}
	old, _ := pinned.Get(coreJobKey(first.ID))
	if old.job.StartedAt != nil || old.job.Copies[0].StartedAt != nil {
		t.Fatal("accepted start mutated a published job")
	}
	clock.Advance(time.Second)
	if err := writer.Write(ctx, func(tx *coreTx) error { return markCoreStarted(tx, first) }); err != nil {
		t.Fatal(err)
	}
	beforeProgress, _ := writer.View().Get(coreJobKey(first.ID))
	badReport := c
	badReport.Attempts = []AttemptReport{{Execution: Execution{ID: first.ID, Attempt: first.Attempt + 1, Progress: 99}, Session: first.Session}}
	if _, err := checkinCore(timeout, writer, coreCheckinConfig{clock: clock, checkpointRoot: root, corePlanningConfig: planning}, badReport); err != nil {
		t.Fatal(err)
	}
	if after, _ := writer.View().Get(coreJobKey(first.ID)); after != beforeProgress {
		t.Fatal("unissued attempt report changed the live job")
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := openCoreRuntime(ctx, path, root, clock, planning, nil, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	view := restarted.writer.View()
	stored, _ := view.Get(coreJobKey(first.ID))
	j := stored.job
	if j.Attempt != first.Attempt || j.Session != first.Session || !j.StartedAt.Equal(startedAt) || !j.Copies[0].StartedAt.Equal(startedAt) {
		t.Fatal("restart lost the exact committed attempt or its start time")
	}
	report, _ := view.Get(coreReportKey(m.ID))
	if report != nil || !capturedContact(view, m.ID).Equal(clock.Now()) || !restarted.restartUntil.Equal(clock.Now().Add(RestartGrace)) {
		t.Fatal("restart did not retain contact and discard runtime report")
	}
}

func capturedContact(view *core.View[coreRecord], id string) time.Time {
	m, _ := view.Get(coreMachineKey(id))
	return m.machine.LastSeen
}
