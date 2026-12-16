package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
)

// ConversionHistory reads an isolated copy of the preserved standalone
// source and its seed. The source has a cluster seal and a handoff fence;
// the seed has the locally checksummed copy of the same conversion rows.
func ConversionHistory(ctx context.Context, dir, cluster string, pin string, progress func(int64, bool), inspect func(uint64, *Tx) error) error {
	return ConversionHistoryFiles(ctx, filepath.Join(dir, "queue.db"), filepath.Join(dir, "seed.db"), cluster, pin, progress, inspect)
}

// ConversionHistoryFiles verifies the same fenced source and sealed seed
// when the member keeps them in separate directories.
func ConversionHistoryFiles(ctx context.Context, sourcePath, seedPath, cluster, pin string, progress func(int64, bool), inspect func(uint64, *Tx) error) error {
	open := func(path string) (*sql.DB, error) {
		name := filepath.Base(path)
		for _, suffix := range []string{"-wal", "-journal"} {
			info, err := os.Stat(path + suffix)
			if err == nil && info.Size() != 0 {
				return nil, fmt.Errorf("retention history requires checkpointed %s", name)
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
		}
		path, err := sqlitePath(path)
		if err != nil {
			return nil, err
		}
		return sql.Open("sqlite", sqliteDSN(path, "mode=ro&immutable=1"))
	}
	seed, err := open(seedPath)
	if err != nil {
		return err
	}
	defer seed.Close()
	copy, err := seed.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer copy.Rollback()
	gotPin, _, err := verifySeedVisit(ctx, copy, measureHistory(progress))
	if err != nil {
		return err
	}
	if gotPin != pin || pin == "" {
		return fmt.Errorf("%w: seed pin differs from projection", ErrManifest)
	}
	source, err := open(sourcePath)
	if err != nil {
		return err
	}
	defer source.Close()
	frozen, err := source.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer frozen.Rollback()
	var sequence uint64
	var fenced bool
	err = frozen.QueryRowContext(ctx, `SELECT sealed_seq,
		EXISTS (SELECT 1 FROM sqlite_schema WHERE type='trigger' AND name='queue_handed_off')
		FROM migration_seals WHERE cluster=? AND length(manifest)=32`, cluster).Scan(&sequence, &fenced)
	if err != nil {
		return fmt.Errorf("conversion seal: %w", err)
	}
	sourceSeq, err := (&Tx{tx: frozen}).Sequence()
	if err != nil {
		return err
	}
	seedTx := &Tx{tx: copy}
	seedSeq, err := seedTx.Sequence()
	if err != nil {
		return err
	}
	if !fenced || sourceSeq != sequence || seedSeq != sequence {
		return fmt.Errorf("%w: seed and fenced source require the same sealed sequence", ErrManifest)
	}
	digest := func(tx *sql.Tx) ([sha256.Size]byte, error) {
		h := sha256.New()
		var rolling rowChecksum
		for _, table := range []string{Jobs, Attempts, Ledger} {
			if err := rolling.scan(ctx, tx, h, measureHistory(progress), table, "SELECT rowid,* FROM "+table+" ORDER BY rowid"); err != nil {
				return [sha256.Size]byte{}, err
			}
		}
		return [sha256.Size]byte(h.Sum(nil)), nil
	}
	frozenRows, err := digest(frozen)
	if err != nil {
		return err
	}
	seedRows, err := digest(copy)
	if err != nil {
		return err
	}
	if frozenRows != seedRows {
		return fmt.Errorf("%w: job, attempt or ledger rows differ from the sealed source", ErrManifest)
	}
	return inspect(sequence, seedTx)
}

func measureHistory(progress func(int64, bool)) visitColumn {
	return func(_ string, _ int64, col int, _ string, _ uint64, size int64, data io.Reader) error {
		n, err := io.Copy(io.Discard, data)
		progress(n, col == 0)
		if err == nil && n != size {
			err = io.ErrUnexpectedEOF
		}
		return err
	}
}

// JobHistory is the exact inventory at one conversion boundary. Attempt
// counters can exceed the size of Attempts when the r6 import kept no files
// for earlier executions. Ledger digests address append rows by identity.
type JobHistory struct {
	Revision    uint64
	AttemptHigh int
	Attempts    []string
	Ledger      map[int64][sha256.Size]byte
}

func (t *Tx) ConversionJob(id string) (JobHistory, bool, error) {
	var control struct {
		Revision    uint64
		Attempt     int
		LastGranted int `json:"last_granted"`
	}
	found, err := t.Get(Jobs, id, &control)
	if err != nil || !found {
		return JobHistory{}, found, err
	}
	h := JobHistory{Revision: control.Revision, AttemptHigh: max(control.Attempt, control.LastGranted), Ledger: map[int64][sha256.Size]byte{}}
	err = t.Scan(Attempts, "job=? ORDER BY id", []any{id}, func(id string, _ []byte) error {
		h.Attempts = append(h.Attempts, id)
		return nil
	})
	if err != nil {
		return h, false, err
	}
	err = t.Scan(Ledger, "job=? ORDER BY n", []any{id}, func(row string, data []byte) error {
		n, err := strconv.ParseInt(row, 10, 64)
		if err == nil {
			h.Ledger[n] = sha256.Sum256(data)
		}
		return err
	})
	return h, true, err
}
