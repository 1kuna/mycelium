package command

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"errors"
	"io"
	"math"
)

// These tables belong to the new generation. Its writer includes Remember
// in the same transaction as the decision. Snapshots must retain the epoch
// row even after the last deadline and receipt have been collected.
const ReceiptSchema = `
CREATE TABLE epoch_state (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    issued INTEGER NOT NULL, deadline INTEGER NOT NULL,
    retired INTEGER NOT NULL CHECK(retired BETWEEN 0 AND issued)
);
INSERT INTO epoch_state VALUES(1,0,0,0);
CREATE TABLE retry_epoch (epoch INTEGER PRIMARY KEY, deadline INTEGER NOT NULL);
CREATE INDEX retry_expiry ON retry_epoch(deadline,epoch);
CREATE TABLE opaque_receipt (
    epoch INTEGER NOT NULL, key_hash BLOB NOT NULL, length INTEGER NOT NULL,
    version INTEGER NOT NULL, semantic BLOB NOT NULL, sequence INTEGER NOT NULL,
    PRIMARY KEY(epoch,key_hash)
) WITHOUT ROWID;
CREATE TABLE opaque_id (
    epoch INTEGER NOT NULL, key_hash BLOB NOT NULL, part INTEGER NOT NULL,
    value BLOB NOT NULL, PRIMARY KEY(epoch,key_hash,part)
) WITHOUT ROWID;
CREATE TRIGGER forget_id AFTER DELETE ON opaque_receipt BEGIN
    DELETE FROM opaque_id WHERE epoch=OLD.epoch AND key_hash=OLD.key_hash;
END;
`

var (
	ErrEpoch    = errors.New("command: unknown or expired retry epoch")
	ErrConflict = errors.New("command: retry identity conflict")
)

// Return the published pair only after committing the issuing command.
// Deadlines are inclusive and monotonic, so retirement always covers a
// prefix. All times are recorded choices, never the replaying host's clock.
type Epoch struct {
	Number       uint64
	RetryThrough int64
}

func Issue(tx *sql.Tx, now, deadline int64) (Epoch, error) {
	if deadline <= now {
		return Epoch{}, ErrEpoch
	}
	var e Epoch
	err := tx.QueryRow(`UPDATE epoch_state SET issued=issued+1, deadline=?
        WHERE deadline<=? AND issued<? RETURNING issued,deadline`, deadline, deadline, math.MaxInt64).Scan(&e.Number, &e.RetryThrough)
	if errors.Is(err, sql.ErrNoRows) {
		return Epoch{}, ErrEpoch
	}
	if err != nil {
		return Epoch{}, err
	}
	_, err = tx.Exec("INSERT INTO retry_epoch VALUES(?,?)", e.Number, e.RetryThrough)
	return e, err
}

// Retire advances only the fence. A later PruneOne uses its own database
// transaction and can observe only a committed watermark.
func Retire(tx *sql.Tx, now int64) (uint64, error) {
	var watermark uint64
	err := tx.QueryRow(`UPDATE epoch_state SET retired=max(retired,coalesce(
        (SELECT epoch FROM retry_epoch WHERE deadline<? ORDER BY deadline DESC,epoch DESC LIMIT 1),0))
        RETURNING retired`, now).Scan(&watermark)
	return watermark, err
}

func PruneOne(db *sql.DB) (bool, error) {
	result, err := db.Exec(`DELETE FROM opaque_receipt WHERE (epoch,key_hash)=(
        SELECT epoch,key_hash FROM opaque_receipt WHERE epoch<=(SELECT retired FROM epoch_state)
        ORDER BY epoch,key_hash LIMIT 1)`)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	if err != nil || n != 0 {
		return n != 0, err
	}
	result, err = db.Exec(`DELETE FROM retry_epoch WHERE epoch=(
        SELECT min(epoch) FROM retry_epoch WHERE epoch<=(SELECT retired FROM epoch_state))`)
	if err != nil {
		return false, err
	}
	n, err = result.RowsAffected()
	return n != 0, err
}

// Identity is a bounded view into the immutable spool. Both the epoch and
// the exact bytes come from the verified descriptor's field boundaries.
type Identity struct {
	epoch uint64
	value *io.SectionReader
}

func (in Input) Identity(src io.ReaderAt) (Identity, error) {
	field, err := in.Field(src, RetryID)
	if err != nil {
		return Identity{}, err
	}
	if in.Epoch == 0 || in.Epoch > math.MaxInt64 {
		return Identity{}, ErrEpoch
	}
	return Identity{epoch: in.Epoch, value: field}, nil
}

func (id Identity) pages(visit func(int64, []byte) error) error {
	buf := make([]byte, page)
	for off := int64(0); off < id.value.Size(); off += page {
		part := buf[:min(page, id.value.Size()-off)]
		if _, err := id.value.ReadAt(part, off); err != nil {
			return err
		}
		if err := visit(off/page, part); err != nil {
			return err
		}
	}
	return nil
}

// Sequence locates the immutable outcome in the generation's paged history.
// The receipt pins that value until reclamation.
type Receipt struct {
	Canonicalizer uint16
	Semantic      [32]byte
	Sequence      uint64
}

func (id Identity) key(tx *sql.Tx, now int64) ([32]byte, error) {
	if id.value == nil {
		return [32]byte{}, ErrEpoch
	}
	var current bool
	err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM retry_epoch
        WHERE epoch=? AND deadline>=? AND epoch>(SELECT retired FROM epoch_state))`, id.epoch, now).Scan(&current)
	if err != nil {
		return [32]byte{}, err
	}
	if !current {
		return [32]byte{}, ErrEpoch
	}
	h := sha256.New()
	err = id.pages(func(_ int64, part []byte) error {
		_, err := h.Write(part)
		return err
	})
	return [32]byte(h.Sum(nil)), err
}

// Lookup runs under the writer before choosing a decoder. A digest hit is
// only an index lookup. Compare the complete original ID before replaying.
func (id Identity) Lookup(tx *sql.Tx, now int64, canonicalize func(uint16) ([32]byte, error)) (*Receipt, error) {
	key, err := id.key(tx, now)
	if err != nil {
		return nil, err
	}
	var r Receipt
	var length int64
	var semantic []byte
	err = tx.QueryRow(`SELECT length,version,semantic,sequence FROM opaque_receipt
        WHERE epoch=? AND key_hash=?`, id.epoch, key[:]).Scan(&length, &r.Canonicalizer, &semantic, &r.Sequence)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if length != id.value.Size() {
		return nil, ErrConflict
	}
	err = id.pages(func(ordinal int64, part []byte) error {
		var value []byte
		err := tx.QueryRow("SELECT value FROM opaque_id WHERE epoch=? AND key_hash=? AND part=?", id.epoch, key[:], ordinal).Scan(&value)
		if err != nil {
			return err
		}
		if !bytes.Equal(value, part) {
			return ErrConflict
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(semantic) != sha256.Size || r.Canonicalizer == 0 || r.Sequence == 0 {
		return nil, ErrIntegrity
	}
	r.Semantic = [32]byte(semantic)
	got, err := canonicalize(r.Canonicalizer)
	if err != nil {
		return nil, err
	}
	if got != r.Semantic {
		return nil, ErrConflict
	}
	return &r, nil
}

// Remember is insert-only. Roll back the entire decision on any error.
func (id Identity) Remember(tx *sql.Tx, now int64, r Receipt) error {
	key, err := id.key(tx, now)
	if err != nil {
		return err
	}
	if r.Canonicalizer != version || r.Sequence == 0 {
		return ErrFormat
	}
	_, err = tx.Exec("INSERT INTO opaque_receipt VALUES(?,?,?,?,?,?)", id.epoch, key[:], id.value.Size(), r.Canonicalizer, r.Semantic[:], r.Sequence)
	if err != nil {
		return err
	}
	return id.pages(func(ordinal int64, part []byte) error {
		_, err := tx.Exec("INSERT INTO opaque_id VALUES(?,?,?,?)", id.epoch, key[:], ordinal, part)
		return err
	})
}
