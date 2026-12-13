package store

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"
	"unicode/utf8"
)

// Operation binds a retry identity to the bytes of a single request.
type Operation struct {
	ID     string
	Digest [sha256.Size]byte
	// A sequenced stream keeps only its latest receipt. The decision
	// validates session succession before it can replace that receipt.
	Session string `json:",omitempty"`
	Round   uint64 `json:",omitempty"`
}

type Receipt struct {
	Operation
	Seq     uint64
	Outcome []byte
}

var ErrOperationConflict = errors.New("store: operation ID reused for a different request")

// HasEffects lets internal maintenance skip a proposal when its prepared
// statements affected no rows. Client calls still require a receipt.
func (t *Tx) HasEffects() bool {
	return t.batch != nil && len(t.batch.Effects) != 0 || t.stream != nil && t.stream.changed
}

// Bump the schema version for changes to the table or column layout in
// columns. A member must understand both versions before applying any row.
const (
	batchFormat = 1
	batchSchema = 1
)

type writeBatch struct {
	Format, Schema int
	Base           uint64
	At             int64 // Unix nanoseconds, assigned once by the writer
	Receipt        Receipt
	JournalOnly    bool `json:",omitzero"` // internal source identity, no client retry
	Effects        []effect
	Counters       map[string]int64
}

// Sequence reads the exact queue version visible to this transaction.
func (t *Tx) Sequence() (uint64, error) {
	var seq uint64
	err := t.tx.QueryRow("SELECT coalesce((SELECT value FROM meta WHERE key='seq'),0)").Scan(&seq)
	return seq, err
}

// Compare with the durable base inside the transaction too. A second handle
// can have a stale in-memory sequence after a different writer commits.
func (d *DB) checkBase(tx *sql.Tx) error {
	seq, err := (&Tx{tx: tx}).Sequence()
	if err != nil {
		return err
	}
	if seq != d.seq {
		return fmt.Errorf("store: expected queue sequence %d, found %d", d.seq, seq)
	}
	return nil
}

// Explicit append IDs advance sqlite_sequence, even if every append is
// deleted in this same batch. Check all high-water marks before publishing.
func counters(tx *sql.Tx) (map[string]int64, error) {
	rows, err := tx.Query("SELECT name, seq FROM sqlite_sequence")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]int64)
	for rows.Next() {
		var table string
		var n int64
		if err := rows.Scan(&table, &n); err != nil {
			return nil, err
		}
		out[table] = n
	}
	return out, rows.Err()
}

// Prepare executes a decision with ordinary read-your-writes semantics and
// rolls it back before returning the proposal. A retry returns its durable
// receipt instead, without invoking fn or taking another sequence.
func (d *DB) Prepare(op Operation, fn func(*Tx) ([]byte, error)) ([]byte, *Receipt, error) {
	return d.prepare(op, fn, 0)
}

// PrepareDecision uses the binary Raft encoding only for replicated writes.
func (d *DB) PrepareDecision(op Operation, fn func(*Tx) ([]byte, error), limit int) ([]byte, *Receipt, error) {
	if d.role != replica || limit <= 0 {
		return nil, nil, errors.New("store: invalid replicated decision")
	}
	return d.prepare(op, fn, limit)
}

func (d *DB) prepare(op Operation, fn func(*Tx) ([]byte, error), limit int) ([]byte, *Receipt, error) {
	if d.role == migrationSeed {
		return nil, nil, errSeed
	}
	if op.ID == "" || !utf8.ValidString(op.ID) {
		return nil, nil, errors.New("store: invalid operation ID")
	}
	d.wmu.Lock()
	defer d.wmu.Unlock()
	tx, err := d.w.Begin()
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	if err := d.checkBase(tx); err != nil {
		return nil, nil, err
	}
	var existing Receipt
	t := &Tx{tx: tx, write: true}
	found, err := t.Get("receipts", op.ID, &existing)
	if err != nil {
		return nil, nil, err
	}
	if found {
		if existing.Operation == op {
			return nil, &existing, nil
		}
		if op.Round == 0 || existing.Round == 0 || op.Session == existing.Session && op.Round <= existing.Round {
			return nil, nil, ErrOperationConflict
		}
	}
	b := writeBatch{Format: batchFormat, Schema: batchSchema, Base: d.seq}
	t.batch = &b
	outcome, err := fn(t)
	if err != nil {
		return nil, nil, err
	}
	b.Receipt = Receipt{Operation: op, Seq: d.seq + 1, Outcome: outcome}
	at := d.clock.Now().UTC()
	b.At = at.UnixNano()
	if err := t.record(Commit{Seq: b.Receipt.Seq, At: at, Changes: t.changes}); err != nil {
		return nil, nil, err
	}
	b.Counters, err = counters(tx)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Rollback(); err != nil {
		return nil, nil, err
	}
	if limit > 0 {
		data, err := b.encodeDecision(limit)
		return data, nil, err
	}
	data, err := b.encode()
	return data, nil, err
}

func (b *writeBatch) encode() ([]byte, error) {
	payload, err := json.Marshal(b)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(payload)
	return append(sum[:], payload...), nil
}

func (b *writeBatch) decode(data []byte) error {
	if len(data) <= sha256.Size {
		return errors.New("store: short batch")
	}
	payload := data[sha256.Size:]
	sum := sha256.Sum256(payload)
	if !bytes.Equal(sum[:], data[:sha256.Size]) {
		return errors.New("store: batch checksum mismatch")
	}
	if err := json.Unmarshal(payload, b); err != nil {
		return err
	}
	return b.validateHeader()
}

func (b *writeBatch) validateHeader() error {
	if b.Format != batchFormat || b.Schema != batchSchema || b.Receipt.ID == "" || b.Receipt.Seq != b.Base+1 {
		return errors.New("store: invalid batch header")
	}
	return nil
}

// ApplyBatch installs an ordered decision on a standalone writer or seed.
// Bound replicas require an indexed ApplyEntry instead.
func (d *DB) ApplyBatch(data []byte) (Receipt, error) {
	if d.role == replica {
		return Receipt{}, errors.New("store: replica requires a committed log position")
	}
	return d.apply(data, nil)
}

func (d *DB) apply(data []byte, p *Position) (Receipt, error) {
	barrier := p != nil && len(data) == 0
	var b writeBatch
	if !barrier {
		if p != nil && len(data) > sha256.Size && data[sha256.Size] == decisionVersion {
			if err := b.decodeDecision(data); err != nil {
				return Receipt{}, err
			}
		} else if err := b.decode(data); err != nil {
			return Receipt{}, err
		}
		if p != nil && b.JournalOnly {
			return Receipt{}, errors.New("store: migration record in Raft log")
		}
	}
	d.wmu.Lock()
	defer d.wmu.Unlock()
	if !barrier && b.Base != d.seq {
		return Receipt{}, fmt.Errorf("store: batch base %d, have %d", b.Base, d.seq)
	}
	tx, err := d.w.Begin()
	if err != nil {
		return Receipt{}, err
	}
	defer tx.Rollback()
	if err := d.checkBase(tx); err != nil {
		return Receipt{}, err
	}
	if d.role == migrationSeed {
		if err := checkSeed(tx); err != nil {
			return Receipt{}, err
		}
	}
	c := Commit{Seq: d.seq}
	if !barrier {
		c, err = d.install(tx, &b, data)
		if err != nil {
			return Receipt{}, err
		}
	}
	if p != nil {
		if err := p.advance(tx, d.seq, c.Seq); err != nil {
			return Receipt{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return Receipt{}, err
	}
	if !barrier {
		d.publish(c, false)
	}
	return b.Receipt, nil
}

func (d *DB) install(tx *sql.Tx, b *writeBatch, data []byte) (Commit, error) {
	journal, err := d.journaling(tx)
	if err != nil {
		return Commit{}, err
	}
	var sum rowChecksum
	if d.role == migrationSeed {
		var saved []byte
		if err := tx.QueryRow("SELECT checksum FROM seed_pin WHERE singleton=1").Scan(&saved); err != nil {
			return Commit{}, err
		}
		if len(saved) != len(sum) {
			return Commit{}, errors.New("store: invalid seed checksum")
		}
		copy(sum[:], saved)
		if err := sum.foldBatch(tx, b); err != nil {
			return Commit{}, err
		}
	}
	for _, e := range b.Effects {
		if err := e.apply(tx); err != nil {
			return Commit{}, err
		}
	}
	if err := b.verify(tx); err != nil {
		return Commit{}, err
	}
	if !b.JournalOnly {
		if err := b.Receipt.save(tx); err != nil {
			return Commit{}, err
		}
	}
	if d.role == migrationSeed {
		if err := sum.foldBatch(tx, b); err != nil {
			return Commit{}, err
		}
		if _, err := tx.Exec("UPDATE seed_pin SET checksum=? WHERE singleton=1", sum[:]); err != nil {
			return Commit{}, err
		}
	}
	if journal {
		if err := appendJournal(tx, b.Receipt.Seq, data); err != nil {
			return Commit{}, err
		}
	}
	c := Commit{Seq: b.Receipt.Seq, At: time.Unix(0, b.At).UTC()}
	rows, err := tx.Query("SELECT seq, at, tbl, id, op, data FROM changes WHERE seq=? ORDER BY n", c.Seq)
	if err != nil {
		return Commit{}, err
	}
	events, err := readChanges(rows, 1)
	if err != nil {
		return Commit{}, err
	}
	if len(events) != 0 {
		c.Changes = events[0].Changes
	}
	return c, nil
}

func (r Receipt) save(tx *sql.Tx) error {
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	stmt := "INSERT INTO receipts(id,data) VALUES(?,?)"
	if r.Round != 0 {
		stmt += " ON CONFLICT(id) DO UPDATE SET data=excluded.data"
	}
	_, err = tx.Exec(stmt, r.ID, raw)
	return err
}

func (b *writeBatch) verify(tx *sql.Tx) error {
	var seq uint64
	if err := tx.QueryRow("SELECT value FROM meta WHERE key='seq'").Scan(&seq); err != nil {
		return err
	}
	actual, err := counters(tx)
	if err != nil {
		return err
	}
	if seq != b.Receipt.Seq || !maps.Equal(actual, b.Counters) {
		return errors.New("store: replayed sequence or append counters diverged")
	}
	return nil
}
