package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"slices"
	"strings"

	"mycelium/v7/internal/paged"
)

// Format 1 stores a signed rowid in sort order. The column ordinal comes
// from the original schema, including the n alias on append tables.
const signBit = uint64(1) << 63

// InlineLimit reserves the rest of a control page for transition fields
// added after conversion, such as stop orders and cancellation times.
const InlineLimit = paged.PageSize / 2

var storageClasses = []string{"null", "integer", "real", "text", "blob"}

func columnKey(table string, row int64, col int) paged.Key {
	return paged.Key{Space: paged.Column, Owner: uint64(slices.Index(sourceTables, table) + 1), Seq: uint64(row) ^ signBit, Ordinal: uint64(col)}
}

func indexed(table string, col int) bool {
	return table != "sqlite_schema" && col > 0 && sourceColumns(table)[col] != "data"
}

func lookupKey(key paged.Key, digest [32]byte) paged.Key {
	return paged.Key{Space: paged.Lookup, Owner: key.Owner<<8 | key.Ordinal, Seq: binary.BigEndian.Uint64(digest[:]), Ordinal: key.Seq}
}

func putColumn(b *paged.Batch, table string, row int64, col int, class string, bits uint64, size int64, data io.Reader) error {
	key := columnKey(table, row, col)
	attr := int64(slices.Index(storageClasses, class))
	if attr < 0 || key.Owner == 0 {
		return paged.ErrCorrupt
	}
	if class == "integer" || class == "real" {
		data = bytes.NewReader(binary.LittleEndian.AppendUint64(nil, bits))
		size = 8
	}
	if !indexed(table, col) {
		return b.Put(key, attr, size, data)
	}
	view := b.View()
	prior, err := view.Seek(key)
	if err != nil && err != io.EOF {
		return err
	}
	if prior.Key == key {
		if err := b.Delete(lookupKey(key, prior.Digest)); err != nil {
			return err
		}
	}
	if err := b.Put(key, attr, size, data); err != nil {
		return err
	}
	written, err := view.Seek(key)
	if err != nil || written.Key != key {
		return errors.Join(err, paged.ErrCorrupt)
	}
	return b.Link(lookupKey(key, written.Digest), attr, key)
}

// ConvertSeed can restart after either side of a replay commit. Conversion
// reads a single verified seed snapshot and replaces the private index.
// The old projection stays readable until the new digest matches.
func (seed *DB) ConvertSeed(ctx context.Context, dst *paged.Store) error {
	if seed.role != migrationSeed {
		return errSeed
	}
	if err := dst.Collect(ctx); err != nil {
		return err
	}
	return seed.Read(func(t *Tx) error {
		if err := checkSeed(t.tx); err != nil {
			return err
		}
		pin, want, err := verifySeed(ctx, t.tx)
		if err != nil {
			return err
		}
		seq, err := t.Sequence()
		if err != nil {
			return err
		}
		base := dst.Current()
		if base.Sequence > seq || base.Term > 1 {
			return paged.ErrBase
		}
		next := paged.Position{Index: base.Index + 1, Term: 1, Sequence: seq}
		return dst.Replace(ctx, base, next, func(b *paged.Batch) error {
			if err := b.BeginSeed(pin); err != nil {
				return err
			}
			got, err := scanSource(ctx, t.tx, projectColumns(ctx, t, b))
			if err != nil {
				return err
			}
			// Bind expiry provenance to the conversion, outside refreshed protection data.
			b.SeedSource(SeedExpiryKey())
			if err := b.Put(SeedExpiryKey(), 0, 1, strings.NewReader("1")); err != nil {
				return err
			}
			b.SeedSource(protectionSource)
			if err := seedProtection(t, b); err != nil {
				return err
			}
			actual, err := PagedDigest(b.View())
			if err != nil {
				return err
			}
			if want != got || actual != want.ordered {
				return ErrManifest
			}
			return nil
		})
	})
}

var protectionSource = paged.Key{Space: paged.Configuration}

func projectColumns(ctx context.Context, t *Tx, b *paged.Batch) visitColumn {
	return func(table string, row int64, col int, class string, bits uint64, size int64, data io.Reader) error {
		b.SeedSource(columnKey(table, row, 0))
		if err := putColumn(b, table, row, col, class, bits, size, data); err != nil {
			return err
		}
		if table == Receivers && col == 1 && size > ReceiverInlineLimit {
			var id bytes.Buffer
			if err := b.View().Copy(columnKey(table, row, col), &id); err != nil {
				return err
			}
			return indexReceiver(b, row, id.String())
		}
		if table == SubmissionDeliveries && col == 2 {
			return indexSubmission(b, row)
		}
		if (table == Machines || table == "receipts") && col == 2 {
			return indexSessions(b, table, row)
		}
		if table == Extensions && col == 2 {
			return indexExtension(b, columnKey(table, row, col))
		}
		if (table == Jobs || table == Attempts) && col == 2 {
			return indexControl(ctx, t.tx, b, columnKey(table, row, col), table)
		}
		return nil
	}
}

// CatchUp consumes every intervening journal sequence. A gap is fatal,
// including when an otherwise complete seed has lost its source pin.
func (j *Journal) CatchUp(ctx context.Context, seed *DB, dst *paged.Store) error {
	if seed.role != migrationSeed {
		return errSeed
	}
	var pin string
	if err := seed.r.QueryRowContext(ctx, "SELECT pin FROM seed_pin WHERE singleton=1").Scan(&pin); err != nil {
		return err
	}
	tail := j.db.Seq()
	for seed.Seq() < tail {
		if err := j.ReplayNext(ctx, seed); err != nil {
			return err
		}
	}
	if err := seed.refreshProjection(ctx, dst, pin); err != nil {
		return err
	}
	return j.AdvanceSeed(pin, dst.Current().Sequence)
}

// PagedDigest replays the original hash framing directly from immutable
// cells. It is independent of the projection digest and local object IDs.
func PagedDigest(v *paged.View) ([32]byte, error) {
	ordered, row := sha256.New(), sha256.New()
	cursor := paged.Key{Space: paged.Column}
	var columns []string
	var table string
	var count int
	var indexes int64
	for {
		r, err := v.Next(cursor)
		if err == io.EOF || err == nil && r.Space != paged.Column {
			break
		}
		if err != nil {
			return [32]byte{}, err
		}
		if r.Owner == 0 || r.Owner > uint64(len(sourceTables)) || r.Attribute < 0 || r.Attribute >= int64(len(storageClasses)) {
			return [32]byte{}, paged.ErrCorrupt
		}
		if r.Owner != cursor.Owner || r.Seq != cursor.Seq {
			if count != len(columns) {
				return [32]byte{}, paged.ErrCorrupt
			}
			if count != 0 {
				ordered.Write(row.Sum(nil))
			}
			row.Reset()
			table = sourceTables[r.Owner-1]
			columns = sourceColumns(table)
			row.Write([]byte(table + "\x00"))
			count = 0
		}
		if int(r.Ordinal) != count || count >= len(columns) {
			return [32]byte{}, paged.ErrCorrupt
		}
		class := storageClasses[r.Attribute]
		// The source hash includes rowid as a cell. Check that the index
		// also addresses that row, even when the sort order is unchanged.
		if columns[count] == "rowid" || columns[count] == "n" && table != "changes" {
			want := sha256.Sum256(binary.LittleEndian.AppendUint64(nil, r.Seq^signBit))
			if class != "integer" || r.Digest != want {
				return [32]byte{}, paged.ErrCorrupt
			}
		}
		if class == "null" && r.Size != 0 {
			return [32]byte{}, paged.ErrCorrupt
		}
		row.Write([]byte(class))
		var header [16]byte
		if class == "integer" || class == "real" {
			if r.Size != 8 {
				return [32]byte{}, paged.ErrCorrupt
			}
			if err := v.Copy(r.Key, row); err != nil {
				return [32]byte{}, err
			}
			row.Write(header[:8])
		} else {
			binary.LittleEndian.PutUint64(header[8:], uint64(r.Size))
			row.Write(header[:])
			if err := v.Copy(r.Key, row); err != nil {
				return [32]byte{}, err
			}
		}
		if indexed(table, count) {
			key := lookupKey(r.Key, r.Digest)
			index, err := v.Seek(key)
			if err != nil || index.Key != key || index.Attribute != r.Attribute || index.Size != r.Size || index.Digest != r.Digest {
				return [32]byte{}, errors.Join(paged.ErrCorrupt, err)
			}
			indexes++
		}
		count++
		cursor = r.Key
	}
	if count != len(columns) {
		return [32]byte{}, paged.ErrCorrupt
	}
	if count != 0 {
		ordered.Write(row.Sum(nil))
	}
	cursor = paged.Key{Space: paged.Lookup}
	for {
		r, err := v.Next(cursor)
		if err == io.EOF || err == nil && r.Space != paged.Lookup {
			break
		}
		if err != nil {
			return [32]byte{}, err
		}
		indexes--
		cursor = r.Key
	}
	if indexes != 0 {
		return [32]byte{}, paged.ErrCorrupt
	}
	return [32]byte(ordered.Sum(nil)), nil
}

// LookupRows streams equal keys in source rowid order. A hash prefix
// narrows the scan, then the actual class and bytes decide equality.
func LookupRows(v *paged.View, table, name string, value any, visit func(int64) error) error {
	col := slices.Index(sourceColumns(table), name)
	if !indexed(table, col) {
		return paged.ErrBase
	}
	var c cell
	if err := c.Scan(value); err != nil {
		return err
	}
	if c.Class == "integer" || c.Class == "real" {
		c.Bytes = binary.LittleEndian.AppendUint64(nil, c.Bits)
	}
	digest := sha256.Sum256(c.Bytes)
	key := lookupKey(columnKey(table, math.MinInt64, col), digest)
	attr := int64(slices.Index(storageClasses, c.Class))
	r, err := v.Seek(key)
	for err == nil && r.Space == key.Space && r.Owner == key.Owner && r.Seq == key.Seq {
		if r.Digest == digest && r.Attribute == attr && r.Size == int64(len(c.Bytes)) {
			equal, err := v.EqualInput(r.Key, c.Bytes)
			if err != nil {
				return err
			}
			if equal && table == Jobs {
				equal, err = VisibleJobRow(v, int64(r.Ordinal^signBit))
				if err != nil {
					return err
				}
			}
			if equal {
				if err := visit(int64(r.Ordinal ^ signBit)); err != nil {
					return err
				}
			}
		}
		r, err = v.Next(r.Key)
	}
	if err == io.EOF {
		return nil
	}
	return err
}

func findRow(v *paged.View, table, name, id string) (int64, error) {
	var row int64
	found := false
	err := LookupRows(v, table, name, id, func(n int64) error {
		if found {
			return paged.ErrCorrupt
		}
		row, found = n, true
		return nil
	})
	if err == nil && !found {
		return 0, sql.ErrNoRows
	}
	return row, err
}

func CopyColumn(v *paged.View, table string, row int64, name string, dst io.Writer) error {
	col := slices.Index(sourceColumns(table), name)
	if col < 0 {
		return paged.ErrBase
	}
	return v.Copy(columnKey(table, row, col), dst)
}

// A standalone machine can still name predecessors from a handoff, and
// a sealed round can retain older fences after the machine was forgotten.
func RetiredSessionKey(machine, session string) paged.Key {
	raw, _ := json.Marshal([2]string{machine, session})
	sum := sha256.Sum256(raw)
	return paged.Key{Space: paged.RetiredSession, Owner: binary.BigEndian.Uint64(sum[:8]), Seq: binary.BigEndian.Uint64(sum[8:16]), Ordinal: binary.BigEndian.Uint64(sum[16:24])}
}

func indexSessions(b *paged.Batch, table string, row int64) error {
	var id bytes.Buffer
	if err := b.View().Copy(columnKey(table, row, 1), &id); err != nil {
		return err
	}
	machine := id.String()
	d := json.NewDecoder(b.View().Reader(columnKey(table, row, 2)))
	var sessions []string
	if table == Machines {
		var m struct {
			Previous []string `json:"previous_sessions"`
		}
		if err := d.Decode(&m); err != nil {
			return err
		}
		sessions = m.Previous
	} else {
		var ok bool
		machine, ok = strings.CutPrefix(machine, "checkin/")
		if !ok {
			return nil
		}
		var r Receipt
		if err := d.Decode(&r); err != nil || r.Round == 0 {
			return err
		}
		var ack struct{ Retired []string }
		if err := json.Unmarshal(r.Outcome, &ack); err != nil {
			return err
		}
		sessions = ack.Retired
	}
	for _, session := range sessions {
		raw, _ := json.Marshal([2]string{machine, session})
		if err := b.Put(RetiredSessionKey(machine, session), 0, int64(len(raw)), bytes.NewReader(raw)); err != nil {
			return err
		}
	}
	return nil
}

// The seed transaction supplies the exact final images. A row written
// repeatedly while the initial conversion ran only needs one replacement.
// Keep the SQL watermark until the paged publication is durable.
func (seed *DB) refreshProjection(ctx context.Context, dst *paged.Store, pin string) error {
	base := dst.Current()
	if base.Index == 0 {
		return seed.ConvertSeed(ctx, dst)
	}
	err := seed.Read(func(t *Tx) error {
		if err := checkSeed(t.tx); err != nil {
			return err
		}
		seq, err := t.Sequence()
		if err != nil {
			return err
		}
		if seq == base.Sequence {
			return dst.CheckSeed(ctx, base, pin)
		}
		// An older projection cannot resume once a different copy has
		// discarded its required suffix.
		var floor uint64
		if err := t.tx.QueryRowContext(ctx, "SELECT seq FROM seed_delta WHERE tbl='' AND n=0").Scan(&floor); err != nil {
			return err
		}
		if floor > base.Sequence {
			return paged.ErrBase
		}
		return dst.RefreshSeed(ctx, base, pin, seq, func(b *paged.Batch) error {
			rows, err := t.tx.QueryContext(ctx, "SELECT tbl,n FROM seed_delta WHERE seq>? ORDER BY tbl,n", base.Sequence)
			if err != nil {
				return err
			}
			defer rows.Close()
			writer := &PagedTx{b: b}
			visit := projectColumns(ctx, t, b)
			var sum rowChecksum
			var meta, protect bool
			for rows.Next() {
				var table string
				var n int64
				if err := rows.Scan(&table, &n); err != nil {
					return err
				}
				if !slices.Contains(sourceTables, table) || table == "sqlite_schema" {
					return ErrManifest
				}
				meta = meta || table == "meta"
				protect = protect || table == Extensions || table == Attempts || table == Jobs
				key := columnKey(table, n, 0)
				if table == Jobs {
					if err := removeSeedJobDemand(b, key.Seq); err != nil {
						return err
					}
				}
				if err := b.ResetSource(key); err != nil {
					return err
				}
				r, err := b.View().Seek(key)
				if err != nil && err != io.EOF {
					return err
				}
				if r.Key == key {
					if err := writer.dropRow(table, n); err != nil {
						return err
					}
				}
				if err := sum.scan(ctx, t.tx, nil, visit, table, "SELECT rowid,* FROM "+table+" WHERE rowid=?", n); err != nil {
					return err
				}
			}
			if err := rows.Err(); err != nil {
				return err
			}
			if !meta {
				return ErrManifest
			}
			if protect {
				if err := b.ResetSource(protectionSource); err != nil {
					return err
				}
				return refreshProtection(t, b)
			}
			return nil
		})
	})
	if err != nil {
		return err
	}
	applied := dst.Current().Sequence
	if applied == base.Sequence {
		return nil
	}
	seed.wmu.Lock()
	defer seed.wmu.Unlock()
	tx, err := seed.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec("UPDATE seed_delta SET seq=max(seq,?) WHERE tbl='' AND n=0", applied); err != nil {
		return err
	}
	if _, err := tx.Exec("DELETE FROM seed_delta WHERE tbl<>'' AND seq<=?", applied); err != nil {
		return err
	}
	return tx.Commit()
}
