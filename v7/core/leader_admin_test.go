package core

import (
	"errors"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

func TestLeaderAdminReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		q, ctx := e.q, t.Context()
		e.checkin("worker", "session")
		if _, err := q.SetHostOff(ctx, contract.HostOff{Machine: "worker", Off: true}); err != nil {
			t.Fatal(err)
		}
		if _, err := q.SetPolicy(ctx, []byte(DefaultPolicy+"# revision one\n"), 0); err != nil {
			t.Fatal(err)
		}
		if err := q.SetParity(ctx, contract.ParityApproval{Project: "p", Work: "extension:task", Kind: "cpu", Evidence: "test"}, false); err != nil {
			t.Fatal(err)
		}
		ext := contract.Extension{Name: "task", Version: "1", Files: map[string][]byte{"run": []byte("command")}}
		if _, err := q.AddExtension(ctx, ext); err != nil {
			t.Fatal(err)
		}
		for _, event := range []string{contract.EventSubmitted, contract.EventCompleted} {
			if err := q.SetReceiver(ctx, "p", event, contract.Receiver{Event: event, URL: "https://example.invalid"}); err != nil {
				t.Fatal(err)
			}
		}
		job, err := q.Submit(ctx, contract.SubmitRequest{Spec: spec("task"), NotifyTarget: contract.EventCompleted})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := q.Cancel(ctx, job.ID); err != nil {
			t.Fatal(err)
		}
		failed := contract.WebhookOutcome{Failures: 1}
		if err := q.RecordSubmissionDelivery(ctx, "job-submission/"+job.ID+"/submitted", failed); err != nil {
			t.Fatal(err)
		}
		if err := q.RecordCompletionDelivery(ctx, job.ID, failed); err != nil {
			t.Fatal(err)
		}
		for _, file := range []contract.FileRef{ref(2), ref(1)} {
			if err := q.FileStored(ctx, file); err != nil {
				t.Fatal(err)
			}
			e.clock.Advance(time.Minute)
		}
		now := e.clock.Now()
		if count, err := q.FailedSubmissions(ctx); err != nil || count != 1 {
			t.Fatalf("missing failed submission: %d %v", count, err)
		}
		if count, err := q.FailedCompletions(ctx, now); err != nil || count != 1 {
			t.Fatalf("missing failed completion: %d %v", count, err)
		}
		v := newVoters(t, e)
		l, stale := v.open(e.cfg), v.open(e.cfg)
		// Compare every return value against the standalone source, including
		// negative lookups and the delivery retry metadata.
		cases := []struct {
			method string
			args   []any
		}{
			{"HostState", []any{ctx, "worker"}},
			{"HostState", []any{ctx, "absent"}},
			{"Policy", []any{ctx}},
			{"Parity", []any{ctx}},
			{"Extension", []any{ctx, "task@1"}},
			{"Extension", []any{ctx, "absent"}},
			{"Extensions", []any{ctx}},
			{"Receiver", []any{ctx, "p", contract.EventSubmitted}},
			{"Receiver", []any{ctx, "p", "absent"}},
			{"CompletionHeads", []any{ctx, now}},
			{"FailedCompletions", []any{ctx, now}},
			{"SubmissionHeads", []any{ctx, now}},
			{"FailedSubmissions", []any{ctx}},
			{"IndexedFile", []any{ref(1).SHA256}},
			{"IndexedFile", []any{ref(3).SHA256}},
			{"OldestFiles", nil},
		}
		for _, tc := range cases {
			var args []reflect.Value
			for _, arg := range tc.args {
				args = append(args, reflect.ValueOf(arg))
			}
			want := reflect.ValueOf(q).MethodByName(tc.method).Call(args)
			var got []reflect.Value
			go func() { got = reflect.ValueOf(l).MethodByName(tc.method).Call(args) }()
			synctest.Wait()
			if got != nil || len(v.wire) == 0 {
				t.Fatalf("%s bypassed fresh quorum", tc.method)
			}
			v.drain()
			if len(got) != len(want) {
				t.Fatalf("%s did not finish after quorum", tc.method)
			}
			for i := range want {
				if !reflect.DeepEqual(got[i].Interface(), want[i].Interface()) {
					t.Fatalf("%s result %d differs from standalone: %+v, want %+v", tc.method, i, got[i].Interface(), want[i].Interface())
				}
			}
		}

		if _, err := drive(v, func() (contract.Job, error) {
			return l.Submit(WithOperationID(ctx, "advance"), contract.SubmitRequest{Spec: spec("next")})
		}); err != nil {
			t.Fatal(err)
		}
		if got, err := drive(v, stale.OldestFiles); !errors.Is(err, shared.ErrUnavailable) || got != nil {
			t.Fatalf("served files on a mismatched image: %v %v", got, err)
		}
	})
}

type viewClock struct {
	contract.Clock
	sampled chan struct{}
}

func (c viewClock) Now() time.Time {
	now := c.Clock.Now()
	select {
	case c.sampled <- struct{}{}:
	default:
	}
	return now
}

func TestStandaloneViewRetentionDuringWrite(t *testing.T) {
	e := newEnv(t)
	sampled := make(chan struct{}, 1)
	e.q.clock = viewClock{e.clock, sampled}
	job := e.submit(spec("task"))
	if _, err := e.q.Cancel(t.Context(), job.ID); err != nil {
		t.Fatal(err)
	}
	// Drain setup samples after the planner exits so only View can signal.
	e.q.wg.Wait()
	select {
	case <-sampled:
	default:
	}
	e.clock.Advance(e.q.resultRetention())
	cutoff := e.clock.Now()
	var view contract.View
	var viewErr error
	done := make(chan struct{})
	seq, err := e.q.db.Write(func(tx *store.Tx) error {
		go func() {
			defer close(done)
			view, viewErr = e.q.View(t.Context())
		}()
		// The standalone writer holds the sequence lock until commit.
		select {
		case <-sampled:
		case <-time.After(5 * time.Second):
			t.Error("View waited for the writer before sampling the clock")
		}
		e.clock.Advance(time.Nanosecond)
		return tx.Put(store.Settings, "example", 1)
	})
	if err != nil {
		t.Fatal(err)
	}
	<-done
	if viewErr != nil || view.Seq != seq || view.At != cutoff ||
		view.Retained != 1 || len(view.Jobs) != 1 || view.Jobs[0].ID != job.ID {
		t.Fatalf("lost view at retention cutoff: %+v %v", view, viewErr)
	}
	if later, err := e.q.View(t.Context()); err != nil || len(later.Jobs) != 0 {
		t.Fatalf("next view retained expired job: %+v %v", later, err)
	}
}

func TestLeaderFileScanAllowsCheckin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		files := make([]contract.FileRef, 1024)
		for i := range files {
			files[i] = ref(i + 1)
		}
		if err := e.q.write(func(tx *store.Tx) error { return tx.SeeFiles(t0, files...) }); err != nil {
			t.Fatal(err)
		}
		v := newVoters(t, e)
		l := v.open(e.cfg)
		resume := make(chan struct{})
		paused := make(chan struct{})
		var count int
		var err error
		go func() {
			count, err = currentRows(t.Context(), l, func(q queueView) (int, error) {
				n := 0
				err := q.read(func(tx *store.Tx) error {
					return tx.Scan(store.Files, "1 ORDER BY seen, id", nil, func(_ string, _ []byte) error {
						n++
						if n == len(files)/2 {
							close(paused)
							<-resume
						}
						return nil
					})
				})
				return n, err
			})
		}()
		v.drain()
		select {
		case <-paused:
		default:
			t.Fatalf("file scan never reached midpoint: %v", err)
		}
		if !l.q.mu.TryLock() {
			close(resume)
			v.drain()
			t.Fatal("file scan held the queue lock")
		}
		l.q.mu.Unlock()
		v.checkin(l, workerRound(1), false)
		close(resume)
		v.drain()
		if err != nil || count != len(files) {
			t.Fatalf("scan interrupted by check-in: %d %v", count, err)
		}
	})
}
