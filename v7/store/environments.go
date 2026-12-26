package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"time"

	"mycelium/v7/localfs"
)

// Most of a job is its environment's files: the lock and the project's own
// manifests. Few differ between jobs, so each set is stored once (#4164).

const jobEnvironment = "json_extract(data, '$.spec.environment.files')"

// environmentsMoved is a key in meta, there once no row holds the files itself.
// Reading every row to index them takes a second or so, so the index comes with
// the next start instead of a write that the queue waits for. The release
// before takes both away, because its rows hold the files.
const environmentsMoved = "INSERT INTO meta VALUES('environments', 1) ON CONFLICT DO NOTHING"

const environmentIndex = `CREATE INDEX IF NOT EXISTS jobs_environment ON jobs(` + jobEnvironment + `) WHERE ` + jobEnvironment + ` IS NOT NULL`

func indexEnvironments(tx *sql.Tx) error {
	var moved bool
	if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM meta WHERE key='environments')").Scan(&moved); err != nil {
		return err
	}
	if !moved {
		var jobs bool
		if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM jobs)").Scan(&jobs); err != nil || jobs {
			return err // see ShareEnvironments
		}
		if _, err := tx.Exec(environmentsMoved); err != nil {
			return err
		}
	}
	_, err := tx.Exec(environmentIndex)
	return err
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

// A write moves up to moveBatch jobs, or contentBytes of them and the rest of
// the last one: a decision waits for that long.
const moveBatch = 10

// contentBytes bounds what one write moves or removes. SQLite reads every page
// of what it removes.
const contentBytes = 2 << 20

// moveRetry is how long a move that failed, on a full disk say, waits.
var moveRetry = 10 * time.Minute

// ShareEnvironments moves the files that rows from an earlier release hold to
// rows of their own, beside the queue. New rows already are that way, so a
// restart only has to go on. The space goes back to the disk when a start
// rebuilds the database (see shrink).
func (d *DB) ShareEnvironments() {
	d.background.Go(func() {
		defer localfs.BackgroundIO()()
		for {
			start := diskClock.Now()
			moved, err := d.shareEnvironments(d.ctx)
			if err == nil && moved > 0 {
				log.Printf("queue: stored the environment files of %d jobs once each in %s", moved, diskClock.Now().Sub(start).Round(time.Millisecond))
			}
			if err == nil || d.ctx.Err() != nil {
				return
			}
			log.Printf("queue: storing each environment's files once: %v", err)
			if d.usable() != nil {
				return
			}
			select {
			case <-d.ctx.Done():
				return
			case <-diskClock.After(moveRetry):
			}
		}
	})
}

type oldEnvironment struct {
	row   int64
	sum   []byte // of the job's row as read
	id    string // of files
	files []byte
}

func (d *DB) shareEnvironments(ctx context.Context) (moved int64, err error) {
	var done bool
	if err := d.r.QueryRow("SELECT EXISTS(SELECT 1 FROM meta WHERE key='environments')").Scan(&done); err != nil || done {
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
					if err := t.putContent(old.id, old.files); err != nil {
						return err
					}
					// The queue may have stored the job again since, in the new form.
					n, err := t.affected("UPDATE jobs SET data=CAST(json_set(CAST(data AS TEXT), '$.spec.environment.files', ?) AS BLOB) WHERE rowid=? AND sum=?", old.id, old.row, old.sum)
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
		_, err := t.tx.Exec(environmentsMoved)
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
	for size < contentBytes && rows.Next() {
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
			old.id = contentID(old.files)
			batch = append(batch, old)
		}
	}
	return batch, after, size, rows.Err()
}
