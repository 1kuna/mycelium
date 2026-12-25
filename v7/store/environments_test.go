package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func environmentJob(id, lock string) *Job {
	at := time.Unix(900, 0).UTC()
	return &Job{ID: id, State: contract.StateSucceeded, FinishedAt: &at, Spec: contract.Spec{Project: "p", Name: "a<b>&\u2028c",
		Environment: contract.Environment{Backend: "uv", LockFile: "uv.lock", Files: map[string][]byte{"uv.lock": []byte(lock), "a<b>&\u2028c.toml": {0, 255}}}}}
}

func sharedRows(t *testing.T, d *DB) (n int) {
	t.Helper()
	if err := d.r.QueryRow("SELECT count(*) FROM manifests").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// asBefore leaves the database as the release before #4164 did.
func asBefore(t *testing.T, d *DB, jobs ...*Job) {
	t.Helper()
	write(t, d, func(tx *Tx) error {
		_, err := tx.tx.Exec("DROP INDEX jobs_environment")
		for _, j := range jobs {
			err = errors.Join(err, tx.Put(Jobs, j.ID, j, j.Spec.Project, live(!j.State.Terminal()), nanos(j.FinishedAt)))
		}
		return err
	})
}

func readJob(t *testing.T, d *DB, id string) (j *Job, raw string) {
	t.Helper()
	if err := d.Read(func(tx *Tx) (err error) {
		if j, err = tx.Job(id); err != nil {
			return err
		}
		data, err := tx.row(Jobs, "id=?", id)
		raw = string(data)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return j, raw
}

// Jobs with the same environment files hold one copy, on disk and in memory,
// until the last of them goes.
func TestEnvironmentFilesAreStoredOnce(t *testing.T) {
	d := openTest(t, filepath.Join(t.TempDir(), "queue.db"))
	defer d.Close()
	jobs := []*Job{environmentJob("a", "same"), environmentJob("b", "same"), environmentJob("c", "other")}
	failed := errors.New("a decision that is not saved")
	if _, err := d.Write(func(tx *Tx) error { return errors.Join(tx.PutJob(jobs[0]), failed) }); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	write(t, d, func(tx *Tx) error { return errors.Join(tx.PutJob(jobs[0]), tx.PutJob(jobs[1]), tx.PutJob(jobs[2])) })
	if n := sharedRows(t, d); n != 2 {
		t.Fatalf("%d sets of files, want 2", n)
	}
	if err := d.Read(func(tx *Tx) error {
		var read []*Job
		err := tx.Jobs("1 ORDER BY id", nil, func(j *Job) error { read = append(read, j); return nil })
		if err != nil || !reflect.DeepEqual(read, jobs) {
			t.Fatalf("read %+v, %v", read, err)
		}
		if reflect.ValueOf(read[0].Spec.Environment.Files).Pointer() != reflect.ValueOf(read[1].Spec.Environment.Files).Pointer() {
			t.Error("two jobs read together hold the same files twice")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for i, left := range []int{2, 1, 0} {
		write(t, d, func(tx *Tx) error { return errors.Join(tx.Delete(Jobs, jobs[i].ID), tx.ExpireShared()) })
		if n := sharedRows(t, d); n != left {
			t.Fatalf("%d sets of files after %d of 3 jobs went, want %d", n, i+1, left)
		}
	}
}

// Rows from the release before move beside the queue's own writes, and
// back again for that release.
func TestEnvironmentFilesMoveAndGoBack(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	d := openTest(t, path)
	var old []*Job
	for i := range 3*moveBatch + 1 {
		old = append(old, environmentJob(fmt.Sprintf("%03d", i), fmt.Sprint("lock ", i%3)))
	}
	old = append(old, &Job{ID: "none", Spec: contract.Spec{Project: "p"}})
	inputs, err := ShareInputs(contract.FileManifest{"data": {SizeBytes: 1}})
	if err != nil {
		t.Fatal(err)
	}
	old[0].TakeInputs(inputs, nil)
	write(t, d, func(tx *Tx) error { return tx.PutInputs(inputs) })
	asBefore(t, d, old...)
	before := map[string]string{}
	for _, j := range old {
		got, raw := readJob(t, d, j.ID)
		if got.EnvironmentID != "" || !reflect.DeepEqual(got.Spec, j.Spec) {
			t.Fatalf("an old row reads as %+v", got)
		}
		before[j.ID] = raw
	}
	write(t, d, (*Tx).ExpireShared)
	if n := sharedRows(t, d); n != 1 {
		t.Fatal("removed shared rows before every job was moved")
	}

	// A start stops partway, and the queue stores a job meanwhile.
	batch, _, _, err := d.oldEnvironments(t.Context(), -1)
	if err != nil || len(batch) != moveBatch {
		t.Fatalf("%d of the first rows, %v", len(batch), err)
	}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if _, err := d.shareEnvironments(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	changed, _ := readJob(t, d, old[1].ID)
	changed.Reason = "changed meanwhile"
	write(t, d, func(tx *Tx) error { return tx.PutJob(changed) })
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = openTest(t, path)
	seq := d.Seq()
	if _, err := d.shareEnvironments(t.Context()); err != nil {
		t.Fatal(err)
	}
	if shared, err := sharesEnvironments(d.r); err != nil || !shared || d.Seq() != seq {
		t.Fatalf("moved: %v, %v, decision %d after %d", shared, err, d.Seq(), seq)
	}
	write(t, d, (*Tx).ExpireShared)
	if n := sharedRows(t, d); n != 4 {
		t.Fatalf("%d shared rows for 3 environments and a list of inputs", n)
	}
	for i, j := range old {
		got, raw := readJob(t, d, j.ID)
		if !reflect.DeepEqual(got.Spec, j.Spec) || strings.Contains(raw, "toml") || (got.Reason != "") != (i == 1) {
			t.Fatalf("a moved row reads as %+v from %s", got, raw)
		}
		// The release before would run a job without the files it can't see.
		if err := json.Unmarshal([]byte(raw), new(Job)); i < len(old)-1 && err == nil {
			t.Fatalf("the release before reads %s", raw)
		}
	}
	if err := d.Verify(t.Context()); err != nil {
		t.Fatal(err)
	}

	if n, err := InlineEnvironments(t.Context(), d); err != nil || n != int64(len(old)-1) {
		t.Fatalf("%d jobs went back: %v", n, err)
	}
	if n := sharedRows(t, d); n != 1 {
		t.Fatalf("%d shared rows for the release before, want its inputs", n)
	}
	for i, j := range old {
		if _, raw := readJob(t, d, j.ID); i != 1 && raw != before[j.ID] {
			t.Fatalf("went back to\n%s, was\n%s", raw, before[j.ID])
		}
	}
	if err := errors.Join(d.Verify(t.Context()), d.Close()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path + damagedSuffix); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}
