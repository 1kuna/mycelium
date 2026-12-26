package store

import (
	"errors"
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

// A queue comes back from the next release, whose jobs name their environment's
// files (#4164): this one reads them, stores its own as before, and makes the
// next release look at every job again.
func TestJobsThatNameTheirEnvironment(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	d := openTest(t, path)
	job := environmentJob("a", "lock")
	write(t, d, func(tx *Tx) error { return tx.PutJob(job) })
	_, before := readJob(t, d, "a")
	write(t, d, func(tx *Tx) error {
		_, err := tx.tx.Exec("INSERT INTO manifests(id, data) SELECT 'digest', CAST(json_extract(data, '$.spec.environment.files') AS BLOB) FROM jobs")
		for _, stmt := range []string{
			"UPDATE jobs SET data=CAST(json_set(CAST(data AS TEXT), '$.spec.environment.files', 'digest') AS BLOB)",
			"CREATE INDEX jobs_environment ON jobs(json_extract(data, '$.spec.environment.files'))",
			"INSERT INTO meta VALUES('environments', 1)",
		} {
			_, failed := tx.tx.Exec(stmt)
			err = errors.Join(err, failed)
		}
		return err
	})
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = openTest(t, path)
	defer d.Close()
	got, raw := readJob(t, d, "a")
	if !reflect.DeepEqual(got, job) || strings.Contains(raw, "toml") {
		t.Fatalf("read %+v from %s", got, raw)
	}
	if j, err := DecodeSummary([]byte(raw)); err != nil || j.Spec.Name != job.Spec.Name {
		t.Fatalf("summary %+v, %v", j, err)
	}
	write(t, d, func(tx *Tx) error { return tx.PutJob(got) })
	if _, raw := readJob(t, d, "a"); raw != before {
		t.Fatalf("stored\n%s, want\n%s", raw, before)
	}
	var marks int
	if err := d.r.QueryRow("SELECT (SELECT count(*) FROM meta WHERE key='environments') + (SELECT count(*) FROM sqlite_schema WHERE name='jobs_environment')").Scan(&marks); err != nil || marks != 0 {
		t.Fatalf("%d marks say that no job holds its files, %v", marks, err)
	}
}
