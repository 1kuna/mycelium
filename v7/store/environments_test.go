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

func expireContent(t *testing.T, d *DB) (parts [][]string) {
	t.Helper()
	if err := d.Read(func(tx *Tx) (err error) { parts, err = tx.UnnamedContent(2); return err }); err != nil {
		t.Fatal(err)
	}
	for _, part := range parts {
		write(t, d, func(tx *Tx) error { return tx.ExpireContent(part) })
	}
	return parts
}

// asBefore leaves the database as the release before #4164 did.
func asBefore(t *testing.T, d *DB, jobs ...*Job) {
	t.Helper()
	write(t, d, func(tx *Tx) error {
		_, err := tx.tx.Exec("DROP INDEX IF EXISTS jobs_environment")
		_, unmarked := tx.tx.Exec("DELETE FROM meta WHERE key='environments'")
		err = errors.Join(err, unmarked)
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
	// A scan per set stopped a queue with 19,370 jobs for 3 s.
	rows, err := d.r.Query("EXPLAIN QUERY PLAN DELETE FROM manifests WHERE " + unnamed)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil || strings.HasPrefix(detail, "SCAN jobs") {
			t.Fatalf("clean-up reads every job for each set: %s, %v", detail, err)
		}
	}
	for i, left := range []int{2, 1, 0} {
		write(t, d, func(tx *Tx) error { return tx.Delete(Jobs, jobs[i].ID) })
		expireContent(t, d)
		if n := sharedRows(t, d); n != left {
			t.Fatalf("%d sets of files after %d of 3 jobs went, want %d", n, i+1, left)
		}
	}
}

// Rows from the release before move beside the queue's own writes.
func TestEnvironmentFilesMove(t *testing.T) {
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
	for _, j := range old {
		got, _ := readJob(t, d, j.ID)
		if got.EnvironmentID != "" || !reflect.DeepEqual(got.Spec, j.Spec) {
			t.Fatalf("an old row reads as %+v", got)
		}
	}
	expireContent(t, d)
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
	if d.Seq() != seq {
		t.Fatalf("the move made decision %d after %d", d.Seq(), seq)
	}
	// The next start indexes what moved.
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = openTest(t, path)
	write(t, d, func(tx *Tx) error { return tx.putContent("nobody", []byte("{}")) })
	expireContent(t, d)
	if n := sharedRows(t, d); n != 4 {
		t.Fatalf("%d shared rows for 3 environments and a list of inputs", n)
	}
	for i, j := range old {
		got, raw := readJob(t, d, j.ID)
		if !reflect.DeepEqual(got.Spec, j.Spec) || strings.Contains(raw, "toml") || (got.Reason != "") != (i == 1) {
			t.Fatalf("a moved row reads as %+v from %s", got, raw)
		}
		// A release that can't read this would run a job without its files.
		if err := json.Unmarshal([]byte(raw), new(Job)); i < len(old)-1 && err == nil {
			t.Fatalf("an older release reads %s", raw)
		}
	}
	if err := errors.Join(d.Verify(t.Context()), d.Close()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path + damagedSuffix); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

// A write holds a few large jobs at most, and always gets on.
func TestLargeEnvironmentsMoveFewAtATime(t *testing.T) {
	d := openTest(t, filepath.Join(t.TempDir(), "queue.db"))
	defer d.Close()
	var jobs []*Job
	for i := range 3 {
		jobs = append(jobs, environmentJob(fmt.Sprint(i), strings.Repeat("x", contentBytes)))
	}
	asBefore(t, d, jobs...)
	if batch, _, _, err := d.oldEnvironments(t.Context(), -1); err != nil || len(batch) != 1 {
		t.Fatalf("%d large jobs in one write, %v", len(batch), err)
	}
	if n, err := d.shareEnvironments(t.Context()); err != nil || n != 3 {
		t.Fatalf("moved %d of 3, %v", n, err)
	}
}

// A write removes little of what no job names, and nothing that a job has named
// since it was found.
func TestUnnamedContentGoesInParts(t *testing.T) {
	d := openTest(t, filepath.Join(t.TempDir(), "queue.db"))
	defer d.Close()
	large := strings.Repeat("x", contentBytes)
	write(t, d, func(tx *Tx) (err error) {
		for i := range 3 {
			err = errors.Join(err, tx.putContent(fmt.Sprint("large", i), []byte(large)), tx.putContent(fmt.Sprint("small", i), []byte("{}")))
		}
		return err
	})
	if parts := expireContent(t, d); len(parts) < 4 || sharedRows(t, d) != 0 {
		t.Fatalf("removed %v, left %d", parts, sharedRows(t, d))
	}
	job := environmentJob("a", "lock")
	job.NameEnvironment()
	write(t, d, func(tx *Tx) error { return errors.Join(tx.PutJob(job), tx.ExpireContent([]string{job.EnvironmentID})) })
	if sharedRows(t, d) != 1 {
		t.Fatal("removed a job's environment")
	}
}

// A move that a full disk stops goes on without a restart.
func TestAFailedMoveTriesAgain(t *testing.T) {
	retry := moveRetry
	moveRetry = 10 * time.Millisecond
	d := openTest(t, filepath.Join(t.TempDir(), "queue.db"))
	defer func() { d.Close(); moveRetry = retry }()
	asBefore(t, d, environmentJob("a", "lock"))
	write(t, d, func(tx *Tx) error {
		_, err := tx.tx.Exec("CREATE TRIGGER full BEFORE INSERT ON manifests BEGIN SELECT RAISE(ABORT, 'no room'); END")
		return err
	})
	d.ShareEnvironments()
	time.Sleep(100 * time.Millisecond)
	if _, raw := readJob(t, d, "a"); !strings.Contains(raw, "toml") {
		t.Fatalf("moved without room: %s", raw)
	}
	write(t, d, func(tx *Tx) error { _, err := tx.tx.Exec("DROP TRIGGER full"); return err })
	for start := time.Now(); ; time.Sleep(10 * time.Millisecond) {
		if _, raw := readJob(t, d, "a"); !strings.Contains(raw, "toml") {
			return
		} else if time.Since(start) > 30*time.Second {
			t.Fatalf("did not move: %s", raw)
		}
	}
}

func TestStoredOptInTranslationSurvivesLegacyRewrite(t *testing.T) {
	job := &Job{Spec: contract.Spec{
		Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"metal"}}, Translate: "cuda"},
		Targets: []contract.ExecutionTarget{
			{OS: "darwin", Arch: "arm64", Platform: "metal"},
			{OS: "darwin"},
			{OS: "linux", Platform: "cuda"},
		},
		Environment: contract.Environment{Platforms: []string{"cuda", "metal"}},
	}}
	authored, err := json.Marshal(job.Spec)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(storedRow(job))
	if err != nil {
		t.Fatal(err)
	}
	// Model an old queue rewriting the job without needs.translate.
	var old struct {
		Spec struct {
			Needs struct {
				Platform contract.Platform `json:"platform"`
			} `json:"needs"`
			Targets     []contract.ExecutionTarget `json:"targets"`
			Environment contract.Environment       `json:"environment"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(raw, &old); err != nil {
		t.Fatal(err)
	}
	if got := old.Spec.Needs.Platform.Required; !reflect.DeepEqual(got, []string{contract.FormCUDAOnMetal}) {
		t.Fatalf("the old queue would see platform %v", got)
	}
	if got := old.Spec.Targets[0].Platform; got != contract.FormCUDAOnMetal {
		t.Fatalf("the old queue would see target platform %q", got)
	}
	if got := old.Spec.Environment.Platforms; !reflect.DeepEqual(got, []string{"cuda", contract.FormCUDAOnMetal}) {
		t.Fatalf("the old queue would see environment platforms %v", got)
	}
	raw, err = json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := DecodeSummary(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []contract.Spec{job.Spec, restored.Spec} {
		got, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(authored) {
			t.Fatalf("spec = %s, want %s", got, authored)
		}
	}
}
