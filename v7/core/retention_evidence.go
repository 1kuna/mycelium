package core

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"path/filepath"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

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
	Manifest [32]byte `json:",omitzero"`
}

type retentionImport struct {
	Proof    retentionProofHeader
	Offset   int64
	AfterRow int64 `json:",omitempty"`
	Complete bool  `json:",omitempty"`
	Rows     []retentionWitness
}

type retentionWitness struct {
	ID  string
	Row int64
}

func historyEvidenceKey(id string) paged.Key { return fileKey(retentionEvidence, id) }

func (w retentionWitness) validAt(key paged.Key) bool {
	return w.Row > 0 && w.ID != "" && historyEvidenceKey(w.ID) == key
}

// This range also contains legacy health delivery rows. Check the record
// when interpreting a change, since witness and health key shapes can overlap.
func possibleHistoryEvidenceChange(key paged.Key) bool {
	return key.Space == paged.Maintenance && key.Owner == retentionEvidence && key != maintenanceKey(retentionEvidence, 0)
}

func (b retentionImport) valid() bool {
	if b.Proof.Root == [32]byte{} || b.Offset < 0 || b.AfterRow < 0 || len(b.Rows) > pruneDecision {
		return false
	}
	if b.Offset != 0 {
		if b.Proof.Pin == "" || b.Proof.Manifest != [32]byte{} || b.AfterRow != 0 || b.Complete {
			return false
		}
	} else if b.Proof.Pin != "" || b.Proof.Manifest == [32]byte{} || b.AfterRow == 0 && !b.Complete {
		return false
	}
	for _, row := range b.Rows {
		if row.ID == "" || len(row.ID) > store.MaxIdentityBytes || row.Row <= 0 {
			return false
		}
	}
	return true
}

func (b retentionImport) bind(source store.ReplicaID, sequence uint64) error {
	if b.Offset != 0 {
		return nil // older ordered imports bind the original projection pin on apply
	}
	if !source.Valid() || b.Proof.Manifest != source.Manifest || b.Proof.Sequence != source.SealedSeq || b.Proof.Sequence > sequence {
		return fmt.Errorf("%w: retention proof does not match the enrolled source", store.ErrManifest)
	}
	return nil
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
	if c.Ordinal == 0 && b.Offset != 0 {
		if err := bindRetentionProof(v, b.Proof, f.Sequence); err != nil {
			return false, err
		}
	}
	if c.Ordinal == uint64(len(b.Rows)) {
		b.Rows = nil
		return true, putJSON(t.Batch(), maintenanceKey(retentionEvidence, 0), b)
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

// Verify conversion once, then bind checked job identities in bounded ordered
// batches. A restart resumes the committed row cursor on the same sealed seed.
func (m *Member) confirmRetentionHistory(ctx context.Context) error {
	var prior retentionImport
	var root paged.Root
	var proven bool
	source := m.exec.retentionSource
	err := m.read(ctx, func(v *paged.View) error {
		root = v.Root()
		marker := store.SeedExpiryKey()
		record, err := v.Seek(marker)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if record.Key == marker {
			proven = true
			return nil
		}
		err = readJSON(v, maintenanceKey(retentionEvidence, 0), &prior)
		if errors.Is(err, paged.ErrMissing) {
			return nil
		}
		return err
	})
	if err != nil || proven || prior.Complete && prior.bind(source, root.Sequence) == nil {
		return err
	}
	seedPath := filepath.Join(m.exec.scratch, "seed.db")
	return store.SealedRetentionHistory(ctx, m.config.DB, seedPath, source, func(sequence uint64, seed *store.Tx) error {
		batch := retentionImport{Proof: retentionProofHeader{Root: root.Digest, Sequence: sequence, Manifest: source.Manifest}}
		if prior.Offset == 0 && prior.bind(source, root.Sequence) == nil {
			batch = prior
		}
		for !batch.Complete {
			err := m.bulkRead(ctx, func(v *paged.View) error {
				if err := batch.bind(source, v.Root().Sequence); err != nil {
					return err
				}
				return batch.confirmRows(v, seed)
			})
			if err != nil {
				return err
			}
			if err := m.request(ctx, command.Request{Op: command.ImportJobHistory}, batch, 0, true, nil); err != nil {
				return err
			}
			batch.Rows = batch.Rows[:0]
		}
		return nil
	})
}

func (b *retentionImport) confirmRows(v *paged.View, seed *store.Tx) error {
	for range pruneDecision {
		row, more, err := store.NextRow(v, store.Jobs, store.AfterRow(store.Jobs, b.AfterRow))
		if err != nil || !more {
			b.Complete = !more && err == nil
			return err
		}
		b.AfterRow = row
		id, err := deliveryColumn(v, store.Jobs, row, "id")
		if err != nil {
			return err
		}
		if err := b.confirmJob(v, seed, row, id); isUncertainExpiry(err) {
			log.Printf("queue retention: unconfirmed conversion evidence id=%q reason=%q", id, err)
		} else if err != nil {
			return err
		}
	}
	return nil
}

func (b *retentionImport) confirmJob(v *paged.View, seed *store.Tx, row int64, id string) error {
	j, err := loadControl(v, id)
	if err != nil || j.SpecRef != store.Column(store.Jobs, row, "data").Seq {
		return err
	}
	baseline, found, err := seed.ConversionJob(id)
	if err != nil {
		return err
	}
	if !found {
		return uncertainExpiry{"job missing from the verified conversion"}
	}
	witness, err := conversionBaseline(id, baseline).witness(v)
	if err == nil {
		b.Rows = append(b.Rows, witness)
	}
	return err
}
