package queue

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

type fakeClock struct{ seconds atomic.Int64 }

func (c *fakeClock) Now() time.Time  { return time.Unix(c.seconds.Load(), 0) }
func (c *fakeClock) advance(s int64) { c.seconds.Add(s) }

type fact struct {
	State, Session, Machine, Parent, Submission string
	Attempt                                     int
	Details                                     []string
}

func testStore(t *testing.T) *Store {
	t.Helper()
	path := filepath.Join(t.TempDir(), "queue.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
		CREATE TABLE queue_state (key TEXT PRIMARY KEY, data BLOB NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	reader, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	return NewStore(db, reader, nil)
}

func TestRecordWalkKeepsOneWALSnapshot(t *testing.T) {
	store := testStore(t)
	ctx := t.Context()
	key := "jobs/a"
	compact := []byte(`{"state":"queued"}`)
	large, err := json.Marshal(map[string]string{"state": "running", "detail": strings.Repeat("x", 2048)})
	if err != nil {
		t.Fatal(err)
	}
	write := func(data []byte) error {
		rows, err := WriteRecord(key, data, 512)
		if err != nil {
			return err
		}
		return store.Commit(ctx, rows)
	}
	if err := write(compact); err != nil {
		t.Fatal(err)
	}
	var records []string
	if err := store.VisitSplitRecords(ctx, "jobs/", func(id string, data []byte) error {
		records = append(records, id+":"+string(data))
		// Move the row to the other representation between the two scans.
		return write(large)
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(records, []string{"a:" + string(compact)}) {
		t.Fatalf("walk did not use one generation: %d records", len(records))
	}
	if current, err := store.ReadRecord(ctx, key); err != nil || string(current) != string(large) {
		t.Fatalf("the writer did not publish the new representation, error %v", err)
	}
}

func testCodec() Codec[fact] {
	return Codec[fact]{
		Clone: func(value *fact) *fact {
			copy := *value
			copy.Details = slices.Clone(value.Details)
			return &copy
		},
		Index: func(value *fact) JobIndex {
			var machines []string
			if value.Machine != "" {
				machines = append(machines, value.Machine)
			}
			return JobIndex{Machines: machines, Waiting: value.State == "queued", Parent: value.Parent,
				SubmissionKey: value.Submission}
		},
		Encode: func(key Key, _, value *fact) ([]Statement, error) {
			if key.Kind == Report {
				return nil, nil
			}
			if value == nil {
				return []Statement{{SQL: "DELETE FROM queue_state WHERE key=?", Args: []any{key.ID}}}, nil
			}
			data, err := json.Marshal(value)
			return []Statement{{SQL: "INSERT OR REPLACE INTO queue_state(key,data) VALUES(?,?)",
				Args: []any{key.ID, data}}}, err
		},
		Fingerprint: func(value *fact) [32]byte {
			data, _ := json.Marshal(value)
			return sha256.Sum256(data)
		},
	}
}

func startTestQueue(t *testing.T, store *Store, clock *fakeClock, initial map[Key]*fact, project Project[fact]) *Queue[fact] {
	t.Helper()
	q := New(Config[fact]{Store: store, Clock: clock, Codec: testCodec(), Initial: initial, Project: project})
	t.Cleanup(q.Close)
	return q
}

func submitWrite(t *testing.T, q *Queue[fact], ctx context.Context, apply func(*Tx[fact]) error) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	if err := q.enqueue(request[fact]{ctx: ctx, apply: apply, done: done}); err != nil {
		t.Fatal(err)
	}
	return done
}

func TestGroupCommitPublishesOnlyDurableOverlays(t *testing.T) {
	local := testStore(t)
	first, releaseFirst := make(chan struct{}), make(chan struct{})
	next, releaseNext := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-releaseFirst:
		default:
			close(releaseFirst)
		}
		select {
		case <-releaseNext:
		default:
			close(releaseNext)
		}
	}()
	failure := errors.New("refused request")
	clock := &fakeClock{}
	calls := 0
	store := NewStore(local.db, local.reader, func(ctx context.Context, rows []Statement) error {
		calls++
		switch calls {
		case 1:
			close(first)
			<-releaseFirst
		case 2:
			close(next)
			<-releaseNext
		}
		return local.Commit(ctx, rows)
	})
	job := Key{Kind: Job, ID: "job"}
	other := Key{Kind: Job, ID: "other"}
	q := startTestQueue(t, store, clock, nil, nil)
	empty := q.View()
	a := submitWrite(t, q, t.Context(), func(tx *Tx[fact]) error {
		tx.Set(job, &fact{State: "queued", Submission: "key", Parent: "parent", Details: []string{"original"}})
		return nil
	})
	<-first
	b := submitWrite(t, q, t.Context(), func(tx *Tx[fact]) error {
		j := tx.Edit(job)
		j.State = "running"
		j.Machine = "worker"
		j.Details[0] = "changed"
		return nil
	})
	c := submitWrite(t, q, t.Context(), func(tx *Tx[fact]) error {
		tx.Edit(job).Details[0] = "discarded"
		return failure
	})
	d := submitWrite(t, q, t.Context(), func(tx *Tx[fact]) error {
		tx.Edit(job).Details[0] = "also discarded"
		panic("broken write")
	})
	cancelled, cancel := context.WithCancel(t.Context())
	e := submitWrite(t, q, cancelled, func(tx *Tx[fact]) error {
		tx.Delete(job)
		return nil
	})
	cancel()
	applied, finish := context.WithCancel(t.Context())
	defer finish()
	var groupTime time.Time
	f := submitWrite(t, q, applied, func(tx *Tx[fact]) error {
		if j, _ := tx.Get(job); j.Details[0] != "changed" || j.State != "running" {
			return errors.New("a rejected overlay escaped")
		}
		groupTime = tx.Now()
		tx.Set(other, &fact{State: "queued"})
		return nil
	})
	g := submitWrite(t, q, t.Context(), func(tx *Tx[fact]) error {
		if !tx.Now().Equal(groupTime) {
			return errors.New("requests in one group saw different clocks")
		}
		return nil
	})
	if j, _ := q.View().Get(job); j != nil {
		t.Fatal("uncommitted job became visible")
	}
	select {
	case err := <-a:
		t.Fatalf("acknowledged before commit: %v", err)
	default:
	}
	close(releaseFirst)
	if err := <-a; err != nil {
		t.Fatal(err)
	}
	<-next
	finish()
	waiting := q.View()
	if want := []string{"job"}; !slices.Equal(slices.Collect(waiting.Waiting()), want) {
		t.Fatalf("group published early: %v", slices.Collect(waiting.Waiting()))
	}
	for _, got := range []struct {
		done <-chan error
		want error
	}{{c, failure}, {d, ErrApplyPanic}, {e, context.Canceled}} {
		if err := <-got.done; !errors.Is(err, got.want) {
			t.Fatalf("request error = %v, want %v", err, got.want)
		}
	}
	close(releaseNext)
	for _, done := range []<-chan error{b, f, g} {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	view := q.View()
	got, rev := view.Get(job)
	if calls != 2 || rev != waiting.Sequence()+1 || view.Sequence() != rev ||
		got.State != "running" || got.Details[0] != "changed" {
		t.Fatalf("commits %d, revision %d, record %+v", calls, rev, got)
	}
	if !slices.Equal(slices.Collect(view.MachineJobs("worker")), []string{"job"}) ||
		!slices.Equal(slices.Collect(view.Pieces("parent")), []string{"job"}) || view.Submission("key") != job.ID {
		t.Fatal("committed job indexes are inconsistent")
	}
	persisted, err := store.ReadRecord(t.Context(), job.ID)
	if err != nil || !json.Valid(persisted) {
		t.Fatalf("acknowledged job absent from SQLite: %v", err)
	}
	old, _ := waiting.Get(job)
	if empty.Submission("key") != "" || old.Details[0] != "original" {
		t.Fatal("published rows changed after their generation")
	}
}

func TestGroupCommitRollsBackSQLiteAndView(t *testing.T) {
	store := testStore(t)
	codec := testCodec()
	encode := codec.Encode
	codec.Encode = func(key Key, before, value *fact) ([]Statement, error) {
		rows, err := encode(key, before, value)
		if key.ID == "fail" {
			rows = append(rows, Statement{SQL: "INSERT INTO missing_table VALUES(1)"})
		}
		return rows, err
	}
	q := New(Config[fact]{Store: store, Clock: &fakeClock{}, Codec: codec})
	t.Cleanup(q.Close)
	view := q.View()
	err := q.Write(t.Context(), func(tx *Tx[fact]) error {
		tx.Set(Key{Kind: Job, ID: "fail"}, &fact{State: "queued"})
		return nil
	})
	if !errors.Is(err, ErrCommit) || view != q.View() {
		t.Fatalf("failed commit returned %v, published = %t", err, view != q.View())
	}
	if _, err := store.ReadRecord(t.Context(), "fail"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("failed commit reached SQLite: %v", err)
	}
}

func TestPublishedRowMutationFailsBeforeCommit(t *testing.T) {
	job := Key{Kind: Job, ID: "job"}
	q := startTestQueue(t, testStore(t), &fakeClock{}, map[Key]*fact{job: {State: "queued"}}, nil)
	err := q.Write(t.Context(), func(tx *Tx[fact]) error {
		row, _ := tx.Get(job)
		row.State = "changed without Edit"
		return nil
	})
	if !errors.Is(err, ErrReadMutated) {
		t.Fatal(fmt.Errorf("published row guard returned %w", err))
	}
}
