package store

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func batchDB(t *testing.T, path string, now time.Time) *DB {
	t.Helper()
	d, err := Open(path, contract.NewFakeClock(now))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

func prepare(t *testing.T, d *DB, id string, fn func(*Tx) error) []byte {
	t.Helper()
	op := Operation{ID: id, Digest: sha256.Sum256([]byte(id))}
	batch, old, err := d.Prepare(op, func(tx *Tx) ([]byte, error) {
		return []byte{0, 0xff}, fn(tx)
	})
	if err != nil || old != nil || len(batch) == 0 {
		t.Fatalf("prepare %s: old=%v err=%v", id, old, err)
	}
	return batch
}

// Compare against an ordinary writer, including SQLite types and rowids.
// Read independently of the batch's column list and encoding.
func tableRows(t *testing.T, d *DB, table string) [][]any {
	t.Helper()
	where := ""
	if table == "meta" {
		where = " WHERE key<>'queue'" // each database has its own ID
	}
	rows, err := d.r.Query("SELECT rowid, * FROM " + table + where + " ORDER BY rowid")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	fields, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var out [][]any
	for rows.Next() {
		values := make([]any, len(fields))
		args := make([]any, len(fields))
		for i := range values {
			args[i] = &values[i]
		}
		if err := rows.Scan(args...); err != nil {
			t.Fatal(err)
		}
		for i, v := range values {
			if f, ok := v.(float64); ok {
				values[i] = math.Float64bits(f)
			}
		}
		out = append(out, values)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestBatchReplay(t *testing.T) {
	now := time.Unix(1000, 123).UTC()
	ordinary := batchDB(t, filepath.Join(t.TempDir(), "ordinary.db"), now)
	leader := batchDB(t, filepath.Join(t.TempDir(), "leader.db"), now)
	peer := batchDB(t, filepath.Join(t.TempDir(), "peer.db"), now.Add(time.Hour))
	if _, err := peer.w.Exec("PRAGMA reverse_unordered_selects=ON"); err != nil {
		t.Fatal(err)
	}
	run := func(id string, fn func(*Tx) error) {
		t.Helper()
		batch := prepare(t, leader, id, fn)
		seq, err := ordinary.Write(fn)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range []*DB{leader, peer} {
			r, err := d.ApplyBatch(batch)
			if err != nil || r.Seq != seq {
				t.Fatalf("apply %s: %+v %v", id, r, err)
			}
			for _, table := range []string{"meta", "changes", "sqlite_sequence", Files, Submissions, Extensions, Jobs, Attempts, Logs, Receivers, CompletionDeliveries, SubmissionDeliveries} {
				want, got := tableRows(t, ordinary, table), tableRows(t, d, table)
				if table == "changes" { // only the batch's log copies whole rows
					for _, rows := range [][][]any{want, got} {
						for i := range rows {
							rows[i] = rows[i][:len(rows[i])-2] // data and sum
						}
					}
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("%s: %s rows differ\ngot  %#v\nwant %#v", id, table, got, want)
				}
			}
		}
	}
	run("initial", func(tx *Tx) error {
		a := &Attempt{Ref: contract.AttemptRef{Job: "job", Attempt: 1}}
		if err := tx.PutAttempt(a); err != nil {
			return err
		}
		a.PeakSamples = map[string]uint64{"ram": 42}
		if err := tx.PutAttempt(a); err != nil {
			return err
		}
		a.Released = true
		if err := tx.PutAttempt(a); err != nil {
			return err
		}
		for id, value := range []any{nil, int64(math.MinInt64), int64(math.MaxInt64), math.Copysign(0, -1), math.SmallestNonzeroFloat64, "", "a\x00\xff", []byte{0, 0xff}} {
			if err := tx.Put(Files, itoa(id), id, value); err != nil {
				return err
			}
		}
		if _, err := tx.insert(Files, `INSERT INTO files(id,data,seen) VALUES('empty',CAST(' { "x": 1 } ' AS BLOB),zeroblob(0))`); err != nil {
			return err
		}
		if err := tx.PutSubmission(&Submission{Project: "p", Key: "key"}); err != nil {
			return err
		}
		if err := tx.Put(Receivers, "p/watch", contract.Receiver{Event: contract.EventSubmitted}); err != nil {
			return err
		}
		for i, id := range []string{"z", "a"} {
			// Earlier registrations can have holes in their implicit rowids.
			if _, err := tx.insert(Extensions, `INSERT INTO extensions(rowid,id,data) VALUES(?,?,json_object('name',?))`, 3+i*5, id, id); err != nil {
				return err
			}
			delivery := contract.SubmissionDelivery{ReceiverName: "watch", Payload: contract.SubmissionWebhook{ID: id, Project: "p", SubmittedAt: now}}
			if err := tx.Put(SubmissionDeliveries, id, delivery); err != nil {
				return err
			}
		}
		j := Job{ID: "job", State: contract.StateSucceeded, Notify: "done", Spec: contract.Spec{Project: "p"}, FinishedAt: &now}
		if err := tx.PutJob(&j); err != nil {
			return err
		}
		if err := tx.RecordCompletion(j.ID, contract.WebhookOutcome{Failures: 2}); err != nil {
			return err
		}
		for i := range 3 {
			if _, err := tx.Append(Logs, i, j.ID, now.UnixNano()); err != nil {
				return err
			}
		}
		return nil
	})
	if err := peer.Read(func(tx *Tx) error {
		var order []string
		if err := tx.ExtensionsInRegistrationOrder(func(e contract.Extension) { order = append(order, e.Name) }); err != nil {
			return err
		}
		heads, _, _, err := tx.SubmissionHeads(now)
		if !reflect.DeepEqual(order, []string{"z", "a"}) || len(heads) != 1 || heads[0].Payload.ID != "z" {
			t.Fatalf("extension or delivery order: %v %+v", order, heads)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	run("limited", func(tx *Tx) error {
		if err := tx.Delete(Extensions, "z"); err != nil {
			return err
		}
		_, err := tx.Exec(Logs, "n IN (SELECT n FROM logs WHERE job=? LIMIT ?)", "job", 1)
		return err
	})
	run("empty", func(tx *Tx) error {
		if _, err := tx.Append(Logs, "last", "job", now.UnixNano()); err != nil {
			return err
		}
		_, err := tx.Exec(Logs, "1")
		return err
	})
	run("next", func(tx *Tx) error {
		n, err := tx.Append(Logs, "next", "job", now.UnixNano())
		if n != 5 {
			t.Fatalf("next append after prune: %d, %v", n, err)
		}
		return err
	})
}

func TestBatchReceiptAndAtomicApply(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	path := filepath.Join(t.TempDir(), "queue.db")
	d := batchDB(t, path, now)
	var commits []Commit
	d.Subscribe(func(c Commit) { commits = append(commits, c) })
	op := Operation{ID: "round", Digest: sha256.Sum256([]byte("round"))}
	empty := prepare(t, d, op.ID, func(tx *Tx) error { return nil })
	write := prepare(t, d, "write", func(tx *Tx) error { return tx.Put(Settings, "k", true) })
	if d.Seq() != 0 || len(commits) != 0 || len(tableRows(t, d, Settings)) != 0 {
		t.Fatal("preparation escaped the transaction")
	}
	corrupt := bytes.Clone(write)
	corrupt[len(corrupt)-1] ^= 1
	if _, err := d.ApplyBatch(corrupt); err == nil {
		t.Fatal("accepted corrupt data")
	}
	if _, err := d.w.Exec(`CREATE TEMP TRIGGER fail BEFORE INSERT ON receipts BEGIN SELECT RAISE(ABORT, 'late failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ApplyBatch(write); err == nil || d.Seq() != 0 || len(commits) != 0 || len(tableRows(t, d, "changes")) != 0 || len(tableRows(t, d, Settings)) != 0 {
		t.Fatalf("late failure leaked state: %v", err)
	}
	if _, err := d.w.Exec("DROP TRIGGER fail"); err != nil {
		t.Fatal(err)
	}
	r, err := d.ApplyBatch(empty)
	if err != nil || r.Seq != 1 || len(commits) != 1 || len(commits[0].Changes) != 0 || !commits[0].At.Equal(now) {
		t.Fatalf("receipt-only apply: %+v %+v %v", r, commits, err)
	}
	if _, err := d.ApplyBatch(write); err == nil {
		t.Fatal("accepted stale proposal")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = batchDB(t, path, now.Add(time.Hour))
	unexpected := func(*Tx) ([]byte, error) {
		t.Fatal("duplicate executed")
		return nil, nil
	}
	if data, old, err := d.Prepare(op, unexpected); err != nil || data != nil || !reflect.DeepEqual(old, &r) || d.Seq() != 1 {
		t.Fatalf("lost reply: %v %v", old, err)
	}
	op.Digest[0] ^= 1
	if _, _, err := d.Prepare(op, unexpected); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("conflict: %v", err)
	}
}

func TestBatchRejectsDivergence(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	d := batchDB(t, filepath.Join(t.TempDir(), "leader.db"), now)
	other := batchDB(t, filepath.Join(t.TempDir(), "other.db"), now)
	for db, id := range map[*DB]string{d: "right", other: "wrong"} {
		if _, err := db.Write(func(tx *Tx) error { return tx.Put(Settings, id, 1) }); err != nil {
			t.Fatal(err)
		}
	}
	data := prepare(t, d, "remove", func(tx *Tx) error { return tx.Delete(Settings, "right") })
	if _, err := other.ApplyBatch(data); err == nil || len(tableRows(t, other, Settings)) != 1 {
		t.Fatal("deleted a different key at the same rowid")
	}
	var batch writeBatch
	if err := batch.decode(data); err != nil {
		t.Fatal(err)
	}
	batch.Schema++
	newer, err := batch.encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.ApplyBatch(newer); err == nil || d.Seq() != 1 {
		t.Fatal("applied an unknown schema")
	}
	if _, err := d.ApplyBatch(data); err != nil {
		t.Fatal(err)
	}
}

// Prune is bounded by rows, even inside one large commit, and a peer
// applying the leader's prune matches the standalone result.
func TestPruneBoundedRows(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	standalone := batchDB(t, filepath.Join(t.TempDir(), "standalone.db"), now)
	leader := batchDB(t, filepath.Join(t.TempDir(), "leader.db"), now)
	peer := batchDB(t, filepath.Join(t.TempDir(), "peer.db"), now)
	for _, db := range []*DB{standalone, leader, peer} {
		for _, size := range []int{1001, 1} {
			if _, err := db.Write(func(tx *Tx) error {
				for i := range size {
					if err := tx.Put(Settings, fmt.Sprint(i), size); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	before := now.Add(time.Second)
	if n, err := standalone.Prune(before, 1000); err != nil || n != 1000 {
		t.Fatalf("standalone removed %d changes: %v", n, err)
	}
	batch := prepare(t, leader, "prune", func(tx *Tx) error {
		n, err := tx.Prune(before, 1000)
		if n != 1000 {
			t.Fatalf("leader selected %d changes: %v", n, err)
		}
		return err
	})
	if _, err := peer.ApplyBatch(batch); err != nil {
		t.Fatal(err)
	}
	for _, db := range []*DB{standalone, peer} {
		got, err := db.Changes(0, 10)
		if err != nil || len(got) != 2 || got[0].Seq != 1 || len(got[0].Changes) != 1 || got[1].Seq != 2 {
			t.Fatalf("expected the last row of the first commit and the second, got %+v: %v", got, err)
		}
	}
}

func TestBatchMigrationAndPrune(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	leader := batchDB(t, filepath.Join(t.TempDir(), "leader.db"), now)
	peer := batchDB(t, filepath.Join(t.TempDir(), "peer.db"), now)
	for _, d := range []*DB{leader, peer} {
		_, err := d.Write(func(tx *Tx) error {
			if _, err := tx.tx.Exec("DELETE FROM meta WHERE key='completion_deliveries'"); err != nil {
				return err
			}
			j := Job{ID: "j", State: contract.StateSucceeded, Notify: "watch", FinishedAt: &now}
			if err := tx.Put(Jobs, j.ID, j, "p", 0, now.UnixNano()); err != nil {
				return err
			}
			return tx.Put(Settings, contract.SettingNotifyDeliveries, map[string]contract.WebhookOutcome{"j": {Failures: 3}})
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	batch := prepare(t, leader, "migration", func(tx *Tx) error {
		if err := tx.migrateCompletions(now); err != nil {
			return err
		}
		n, err := tx.Prune(now.Add(time.Second), 10)
		if n != 2 {
			t.Fatalf("removed %d events, %v", n, err)
		}
		return err
	})
	if _, err := peer.ApplyBatch(batch); err != nil {
		t.Fatal(err)
	}
	if len(tableRows(t, peer, "changes")) != 0 || len(tableRows(t, peer, Settings)) != 0 {
		t.Fatal("retained pruned events or legacy outcomes")
	}
	var marker int
	if err := peer.r.QueryRow("SELECT value FROM meta WHERE key='completion_deliveries'").Scan(&marker); err != nil || marker != 1 {
		t.Fatalf("migration marker %d: %v", marker, err)
	}
	if err := peer.Read(func(tx *Tx) error {
		var outcome contract.WebhookOutcome
		found, err := tx.Get(CompletionDeliveries, "j", &outcome)
		if !found || outcome.Failures != 3 {
			t.Fatalf("lost retry: %+v %v", outcome, err)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}
