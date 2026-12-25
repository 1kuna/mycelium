package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"time"

	"mycelium/v7/localfs"
)

// Most of a job is its environment's files: the lock and the project's own
// manifests. Few differ between jobs, so each set is stored once (#4164).

const jobEnvironment = "json_extract(data, '$.spec.environment.files')"

// environmentIndex exists once no row holds the files themselves.
const environmentIndex = `CREATE INDEX IF NOT EXISTS jobs_environment ON jobs(` + jobEnvironment + `) WHERE ` + jobEnvironment + ` IS NOT NULL`

type rowQuerier interface {
	QueryRow(string, ...any) *sql.Row
}

func sharesEnvironments(q rowQuerier) (shared bool, err error) {
	err = q.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='jobs_environment')").Scan(&shared)
	return shared, err
}

// NameEnvironment works out EnvironmentID, which takes as long as storing the
// files did. Storing the job does it otherwise.
func (j *Job) NameEnvironment() (files []byte) {
	if j.EnvironmentID == "" && len(j.Spec.Environment.Files) > 0 {
		files, _ = json.Marshal(j.Spec.Environment.Files) // bytes always encode
		j.EnvironmentID = contentID(files)
	}
	return files
}

// putEnvironment stores the files of j's environment unless they are there.
// Having an ID doesn't mean that: the transaction that stored them can have failed.
func (t *Tx) putEnvironment(j *Job) error {
	if !t.write {
		return errReadOnly
	}
	data := j.NameEnvironment()
	if j.EnvironmentID == "" {
		return nil
	}
	if _, ok := t.environments[j.EnvironmentID]; ok {
		return nil
	}
	var stored bool
	err := t.tx.QueryRow("SELECT EXISTS(SELECT 1 FROM "+manifests+" WHERE id=?)", j.EnvironmentID).Scan(&stored)
	if err == nil && !stored {
		if len(j.Spec.Environment.Files) == 0 {
			return fmt.Errorf("store: job %s names environment files %s without having them", j.ID, j.EnvironmentID)
		}
		if data == nil {
			data, _ = json.Marshal(j.Spec.Environment.Files)
		}
		err = t.putContent(j.EnvironmentID, data)
	}
	if err == nil {
		t.keepEnvironment(j.EnvironmentID, j.Spec.Environment.Files)
	}
	return err
}

func (t *Tx) keepEnvironment(id string, files map[string][]byte) {
	if t.environments == nil {
		t.environments = map[string]map[string][]byte{}
	}
	t.environments[id] = files
}

// environment reads a set of files once per transaction, so jobs loaded
// together share it in memory too. Nobody may change it.
func (t *Tx) environment(id string) (files map[string][]byte, err error) {
	if files, ok := t.environments[id]; ok {
		return files, nil
	}
	data, err := t.row(manifests, "id=?", id)
	if err == nil {
		err = json.Unmarshal(data, &files)
	}
	if err != nil {
		return nil, fmt.Errorf("store: environment files %s: %w", id, err)
	}
	t.keepEnvironment(id, files)
	return files, nil
}

// moveBatch is how many jobs one write moves: a decision waits for that long.
const moveBatch = 10

// ShareEnvironments moves the files that rows from an earlier release hold to
// rows of their own, beside the queue. New rows already are that way, so a
// restart only has to go on. The space goes back to the disk when a start
// rebuilds the database (see shrink).
func (d *DB) ShareEnvironments() {
	d.background.Go(func() {
		defer localfs.BackgroundIO()()
		start := diskClock.Now()
		moved, err := d.shareEnvironments(d.ctx)
		if err != nil && d.ctx.Err() == nil {
			log.Printf("queue: storing each environment's files once: %v", err)
		} else if err == nil && moved > 0 {
			log.Printf("queue: stored the environment files of %d jobs once each in %s", moved, diskClock.Now().Sub(start).Round(time.Millisecond))
		}
	})
}

type oldEnvironment struct {
	row   int64
	sum   []byte // of the job's row as read
	files []byte
}

func (d *DB) shareEnvironments(ctx context.Context) (moved int64, err error) {
	if done, err := sharesEnvironments(d.r); err != nil || done {
		return 0, d.check(err)
	}
	for after, more := int64(math.MinInt64), true; more; {
		start := diskClock.Now()
		var batch []oldEnvironment
		var size int64
		if batch, after, size, err = d.oldEnvironments(ctx, after); err != nil {
			return moved, d.check(err)
		}
		more = size > 0
		if len(batch) > 0 {
			_, err = d.Write(func(t *Tx) error {
				for _, old := range batch {
					id := contentID(old.files)
					if err := t.putContent(id, old.files); err != nil {
						return err
					}
					// The queue may have stored the job again since, in the new form.
					n, err := t.affected("UPDATE jobs SET data=CAST(json_set(CAST(data AS TEXT), '$.spec.environment.files', ?) AS BLOB) WHERE rowid=? AND sum=?", id, old.row, old.sum)
					if err != nil {
						return err
					}
					moved += n
				}
				return nil
			})
			if err != nil {
				return moved, err
			}
			select {
			case d.committed <- struct{}{}:
			default:
			}
		}
		if err := Yield(ctx, start, size); err != nil {
			return moved, err
		}
	}
	_, err = d.Write(func(t *Tx) error {
		_, err := t.tx.Exec(environmentIndex)
		return err
	})
	return moved, err
}

// oldEnvironments reads the next few jobs, and the files of those that hold
// them. It gives the last row it read and how much it read, 0 at the end.
func (d *DB) oldEnvironments(ctx context.Context, after int64) (batch []oldEnvironment, last, size int64, err error) {
	rows, err := d.r.QueryContext(ctx, `SELECT rowid, id, sum, octet_length(data), CASE json_type(data, '$.spec.environment.files') WHEN 'object' THEN CAST(`+jobEnvironment+` AS BLOB) END, `+
		(&Tx{}).intact(Jobs, "")+` FROM jobs WHERE rowid>? ORDER BY rowid LIMIT ?`, after, moveBatch)
	if err != nil {
		return nil, after, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var old oldEnvironment
		var id string
		var held int64
		var intact bool
		if err := rows.Scan(&old.row, &id, &old.sum, &held, &old.files, &intact); err != nil {
			return nil, after, 0, err
		}
		if !intact {
			return nil, after, 0, corruptRow(Jobs, id)
		}
		if after, size = old.row, size+held; old.files != nil {
			batch = append(batch, old)
		}
	}
	return batch, after, size, rows.Err()
}

// InlineEnvironments undoes ShareEnvironments on a closed queue's database, for
// the release before it. It is one transaction, which needs room for the files.
func InlineEnvironments(ctx context.Context, d *DB) (jobs int64, err error) {
	var need uint64
	const own = "(SELECT CAST(data AS TEXT) FROM " + manifests + " WHERE id=json_extract(jobs.data, '$.spec.environment.files'))"
	if err := d.r.QueryRowContext(ctx, "SELECT coalesce(sum(length("+own+")),0) FROM jobs WHERE json_type(data, '$.spec.environment.files')='text'").Scan(&need); err != nil {
		return 0, d.check(err)
	}
	if err := RoomFor(2*need, d.path); err != nil {
		return 0, err
	}
	_, err = d.Write(func(t *Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := t.tx.Exec("DROP INDEX IF EXISTS jobs_environment"); err != nil {
			return err
		}
		var lost sql.NullString
		if err := t.tx.QueryRow("SELECT min(id) FROM jobs WHERE json_type(data, '$.spec.environment.files')='text' AND " + own + " IS NULL").Scan(&lost); err != nil {
			return err
		} else if lost.Valid {
			return errors.New("store: job " + lost.String + " names environment files that are not there")
		}
		if jobs, err = t.affected("UPDATE jobs SET data=CAST(json_set(CAST(data AS TEXT), '$.spec.environment.files', json(" + own + ")) AS BLOB) WHERE json_type(data, '$.spec.environment.files')='text'"); err != nil {
			return err
		}
		_, err := t.tx.Exec("DELETE FROM " + manifests + " WHERE NOT EXISTS (SELECT 1 FROM jobs INDEXED BY jobs_inputs WHERE " + jobInputs + "=manifests.id)")
		return err
	})
	return jobs, err
}
