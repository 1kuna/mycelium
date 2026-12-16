package core

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

const retentionProofFile = "retention-proof.jsonl"

type conversionEvidence struct {
	ID          string
	Revision    uint64
	AttemptHigh int
	Attempts    [32]byte
	LedgerHigh  int64
	Ledger      [32]byte
}

func conversionBaseline(id string, h store.JobHistory) conversionEvidence {
	attempts := slices.Clone(h.Attempts)
	slices.Sort(attempts)
	raw, _ := json.Marshal(attempts)
	e := conversionEvidence{ID: id, Revision: h.Revision, AttemptHigh: h.AttemptHigh, Attempts: sha256.Sum256(raw)}
	ledger := sha256.New()
	for _, row := range slices.Sorted(maps.Keys(h.Ledger)) {
		e.LedgerHigh = row
		ledger.Write(binary.BigEndian.AppendUint64(nil, uint64(row)))
		digest := h.Ledger[row]
		ledger.Write(digest[:])
	}
	ledger.Sum(e.Ledger[:0])
	return e
}

func (e conversionEvidence) verify(v *paged.View, j *pagedJob, attempts map[int]bool) error {
	high := max(j.Attempt, j.LastGranted)
	if j.ID != e.ID || high < e.AttemptHigh || j.Revision < e.Revision {
		return uncertainExpiry{"job disagrees with the verified conversion baseline"}
	}
	var original []string
	later := 0
	for n := range attempts {
		switch {
		case n > high || n <= 0:
			return uncertainExpiry{fmt.Sprintf("unexpected grant %d with current counter %d", n, high)}
		case n > e.AttemptHigh:
			later++
		default:
			original = append(original, store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: n}))
		}
	}
	slices.Sort(original)
	raw, _ := json.Marshal(original)
	if sha256.Sum256(raw) != e.Attempts || later != high-e.AttemptHigh {
		return uncertainExpiry{"attempt identities disagree with the verified conversion and subsequent grants"}
	}
	if e.LedgerHigh == 0 && j.Revision != e.Revision {
		return uncertainExpiry{"conversion ledger was empty and the first post-conversion entry is unproven"}
	}
	ledger := sha256.New()
	err := store.LookupRows(v, store.Ledger, "job", j.ID, func(row int64) error {
		if row > e.LedgerHigh {
			return errFirst
		}
		key := store.Column(store.Ledger, row, "data")
		record, err := v.Seek(key)
		if err != nil && err != io.EOF {
			return err
		}
		if record.Key != key {
			return paged.ErrMissing
		}
		ledger.Write(binary.BigEndian.AppendUint64(nil, uint64(row)))
		ledger.Write(record.Digest[:])
		return nil
	})
	if err != nil && !errors.Is(err, errFirst) {
		return err
	}
	var digest [32]byte
	ledger.Sum(digest[:0])
	if digest != e.Ledger {
		return uncertainExpiry{"ledger prefix disagrees with the verified conversion"}
	}
	return nil
}

type retentionProofHeader struct {
	Pin      string
	Root     [32]byte
	Sequence uint64
}

type retentionImport struct {
	Proof  retentionProofHeader
	Offset int64
	Rows   []retentionWitness
}

type retentionWitness struct {
	ID  string
	Row int64
}

func historyEvidenceKey(id string) paged.Key { return fileKey(retentionEvidence, id) }

func historyEvidenceChange(key paged.Key) bool {
	return key.Space == paged.Maintenance && key.Owner == retentionEvidence && key != maintenanceKey(retentionEvidence, 0)
}

func (b retentionImport) valid() bool {
	if b.Proof.Pin == "" || b.Proof.Root == [32]byte{} || b.Offset <= 0 || len(b.Rows) > pruneDecision {
		return false
	}
	for _, row := range b.Rows {
		if row.ID == "" || len(row.ID) > store.MaxIdentityBytes || row.Row <= 0 {
			return false
		}
	}
	return true
}

func bindRetentionProof(v *paged.View, proof retentionProofHeader, sequence uint64) error {
	pin, err := v.ConversionPin()
	if err != nil {
		return err
	}
	if pin == "" || pin != proof.Pin || proof.Sequence > sequence {
		return fmt.Errorf("%w: retention proof does not match the serving conversion", store.ErrManifest)
	}
	return nil
}

func (b retentionImport) apply(v *paged.View, t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	if c.Ordinal == 0 {
		if err := bindRetentionProof(v, b.Proof, f.Sequence); err != nil {
			return false, err
		}
	}
	if c.Ordinal == uint64(len(b.Rows)) {
		return true, putJSON(t.Batch(), maintenanceKey(retentionEvidence, 0), retentionImport{Proof: b.Proof, Offset: b.Offset})
	}
	row := b.Rows[c.Ordinal]
	c.Ordinal++
	// Once the live reader has verified history, serving can only append
	// to it or detach the whole job. Recheck the row identity before writing
	// the witness so an overlapping detach leaves no orphan marker.
	key, err := store.PagedData(v, store.Jobs, row.ID)
	if errors.Is(err, paged.ErrMissing) || err == nil && store.RowNumber(key) != row.Row {
		return false, nil
	} else if err != nil {
		return false, err
	}
	return false, putJSON(t.Batch(), historyEvidenceKey(row.ID), row)
}

func (e conversionEvidence) witness(v *paged.View) (retentionWitness, error) {
	key, err := store.PagedData(v, store.Jobs, e.ID)
	if err != nil {
		return retentionWitness{}, err
	}
	j, err := loadControl(v, e.ID)
	if err != nil {
		return retentionWitness{}, err
	}
	if j.SpecRef != key.Seq {
		return retentionWitness{}, uncertainExpiry{"job is outside the verified conversion"}
	}
	attempts := map[int]bool{}
	err = store.LookupRows(v, store.Attempts, "job", e.ID, func(n int64) error {
		a, err := attemptRow(v, n)
		if err != nil {
			return err
		}
		if a.Ref.Job != e.ID || a.Ref.Attempt <= 0 || attempts[a.Ref.Attempt] {
			return uncertainExpiry{fmt.Sprintf("invalid attempt identity %v", a.Ref)}
		}
		attempts[a.Ref.Attempt] = true
		return nil
	})
	if err != nil {
		return retentionWitness{}, err
	}
	if err := e.verify(v, j, attempts); err != nil {
		return retentionWitness{}, err
	}
	return retentionWitness{ID: e.ID, Row: store.RowNumber(key)}, nil
}

// importRetentionProof reads an operator-published file in the private member
// directory. Each decision records its next file offset with the evidence.
func (m *Member) importRetentionProof(ctx context.Context) error {
	file, err := os.Open(filepath.Join(m.exec.scratch, retentionProofFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()
	read := bufio.NewReaderSize(file, 4096)
	var batch retentionImport
	header, err := read.ReadSlice('\n')
	if err != nil {
		return err
	}
	if err := json.Unmarshal(header, &batch.Proof); err != nil {
		return err
	}
	batch.Offset = int64(len(header))
	err = m.read(ctx, func(v *paged.View) error {
		if err := bindRetentionProof(v, batch.Proof, v.Root().Sequence); err != nil {
			return err
		}
		var prior retentionImport
		err := readJSON(v, maintenanceKey(retentionEvidence, 0), &prior)
		if err != nil && !errors.Is(err, paged.ErrMissing) {
			return err
		}
		if prior.Proof == batch.Proof {
			batch.Offset = max(batch.Offset, prior.Offset)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if _, err := file.Seek(batch.Offset, io.SeekStart); err != nil {
		return err
	}
	read.Reset(file)
	var scanned int
	var examined, confirmed int
	for {
		line, err := read.ReadSlice('\n')
		if err != nil && err != io.EOF {
			return err
		}
		if err == io.EOF && len(line) != 0 {
			return io.ErrUnexpectedEOF
		}
		if err == nil {
			var row conversionEvidence
			if err := json.Unmarshal(line, &row); err != nil {
				return err
			}
			if row.ID == "" || len(row.ID) > store.MaxIdentityBytes || row.AttemptHigh < 0 || row.LedgerHigh < 0 {
				return command.ErrFormat
			}
			err := m.bulkRead(ctx, func(v *paged.View) error {
				witness, err := row.witness(v)
				if err == nil {
					batch.Rows = append(batch.Rows, witness)
				}
				return err
			})
			var uncertain uncertainExpiry
			if errors.As(err, &uncertain) || errors.Is(err, paged.ErrMissing) || errors.Is(err, paged.ErrCorrupt) {
				log.Printf("queue retention: unconfirmed conversion evidence for job id=%q reason=%q", row.ID, err)
			} else if err != nil {
				return err
			}
			scanned++
			batch.Offset += int64(len(line))
		}
		if scanned == pruneDecision || err == io.EOF {
			if scanned != 0 {
				req := command.Request{Op: command.ImportJobHistory}
				if err := m.request(ctx, req, batch, 0, true, nil); err != nil {
					return err
				}
				examined += scanned
				confirmed += len(batch.Rows)
				batch.Rows = batch.Rows[:0]
				scanned = 0
			}
			if err == io.EOF {
				if examined != 0 {
					log.Printf("queue retention: conversion proof applied examined=%d confirmed=%d", examined, confirmed)
				}
				return nil
			}
		}
	}
}
