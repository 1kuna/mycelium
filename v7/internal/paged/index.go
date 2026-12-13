package paged

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sort"
)

// Negative generation IDs address packed indexes. Positive IDs keep
// the legacy facts layout for seeds, snapshot installs and replay.
// The directory belongs to a generation. Leaves are immutable and shared
// until an edit replaces one. The reverse order finds the first key using
// an object without walking earlier generations or all of its aliases.
const indexSchema = `
CREATE TABLE IF NOT EXISTS index_pages(
 id INTEGER PRIMARY KEY, data BLOB NOT NULL CHECK(length(data) BETWEEN 1 AND 65536), digest BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS directory(
 gen INTEGER NOT NULL, kind INTEGER NOT NULL, lo BLOB NOT NULL, page INTEGER NOT NULL,
 PRIMARY KEY(gen,kind,lo)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS directory_page ON directory(page);
CREATE TRIGGER IF NOT EXISTS release_leaf AFTER DELETE ON directory
 WHEN NOT EXISTS(SELECT 1 FROM directory WHERE page=old.page)
 BEGIN DELETE FROM index_pages WHERE id=old.page; END;

CREATE TABLE IF NOT EXISTS indexed(
 gen INTEGER PRIMARY KEY, payload INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS changed_keys(
 gen INTEGER NOT NULL,k BLOB NOT NULL,PRIMARY KEY(gen,k)) WITHOUT ROWID;
`

// Key, attribute, length, SHA-256 and local object. Only the first 74
// bytes participate in the logical hash. Reverse rows are object, key.
const (
	keyWidth     = 26
	recordWidth  = keyWidth + 8 + 8 + sha256.Size
	leafCapacity = 128
	minLeaf      = leafCapacity / 3
)

type ordering uint8

const (
	primary ordering = iota
	reverse
)

func (o ordering) width() int {
	if o == reverse {
		return 8 + keyWidth
	}
	return recordWidth + 8
}

func (o ordering) prefix() int {
	if o == reverse {
		return 8 + keyWidth
	}
	return keyWidth
}

type directory struct {
	ctx  context.Context
	db   statements
	gen  int64
	kind ordering
}

type leaf struct {
	lo, data []byte
}

// One private continuation or pinned generation owns this small working
// set. Only hits strictly inside a leaf are usable without another seek.
// On replacement the old leaf is evicted before editing the directory.
type leafCache struct {
	pages [24]struct {
		gen  int64
		kind ordering
		leaf
	}
	cursor int
}

func (d directory) cache() *leafCache {
	if step, ok := d.db.(*stepTx); ok {
		return step.cache
	}
	return nil
}

func (c *leafCache) remember(d directory, p leaf) {
	slot := &c.pages[c.cursor]
	slot.gen, slot.kind, slot.leaf = d.gen, d.kind, p
	c.cursor = (c.cursor + 1) % len(c.pages)
}

func (d directory) load(key []byte, next bool) (leaf, error) {
	cache := d.cache()
	if cache != nil && !next {
		for i := range cache.pages {
			page := &cache.pages[i]
			if page.gen != d.gen || page.kind != d.kind || len(page.data) == 0 || bytes.Compare(key, page.lo) < 0 {
				continue
			}
			last := page.data[len(page.data)-d.kind.width():]
			if bytes.Compare(key, last[:d.kind.prefix()]) <= 0 {
				step := d.db.(*stepTx)
				step.operations--
				if step.operations < 0 {
					return leaf{}, ErrBusy
				}
				return page.leaf, nil
			}
		}
	}
	const selectPage = "SELECT lo,data,digest FROM directory JOIN index_pages ON page=id WHERE gen=? AND kind=? AND "
	query := selectPage + "lo<=? ORDER BY lo DESC LIMIT 1"
	if next {
		query = selectPage + "lo>? ORDER BY lo LIMIT 1"
	}
	var p leaf
	var digest []byte
	err := d.db.QueryRowContext(d.ctx, query, d.gen, d.kind, key).Scan(&p.lo, &p.data, &digest)
	if errors.Is(err, sql.ErrNoRows) {
		return leaf{}, io.EOF
	}
	if err != nil {
		return leaf{}, err
	}
	if !p.valid(d.kind, digest) {
		return leaf{}, ErrCorrupt
	}
	if cache != nil {
		cache.remember(d, p)
	}
	return p, nil
}

func (p leaf) valid(kind ordering, digest []byte) bool {
	return len(p.data) > 0 && len(p.data)%kind.width() == 0 && len(p.data) <= leafCapacity*kind.width() &&
		bytes.Equal(p.lo, p.data[:kind.prefix()]) && len(digest) == sha256.Size && sha256.Sum256(p.data) == [32]byte(digest)
}

func (d directory) offset(data, key []byte, strict bool) int {
	width := d.kind.width()
	return width * sort.Search(len(data)/width, func(i int) bool {
		cmp := bytes.Compare(data[i*width:i*width+d.kind.prefix()], key)
		return cmp > 0 || !strict && cmp == 0
	})
}

// rangeFrom returns the suffix of a single page. Each subsequent fetch
// starts strictly after its last key, even across a split or a restart.
func (d directory) rangeFrom(key []byte, strict bool) ([]byte, error) {
	p, err := d.load(key, false)
	if err == nil {
		pos := d.offset(p.data, key, strict)
		if pos < len(p.data) {
			return p.data[pos:], nil
		}
	} else if err != io.EOF {
		return nil, err
	}
	p, err = d.load(key, true)
	return p.data, err
}

// Traversal rows have private lifetime and never enter the shared
// directory. Merge them into seeks only when crossing the Work space.
func (d directory) record(k Key, strict, backwards bool) (Record, int64, error) {
	var r Record
	var id int64
	var err error
	if k.Space != Work {
		r, id, err = d.packedRecord(k, strict, backwards)
		if err != nil && err != io.EOF {
			return r, id, err
		}
		if backwards {
			if k.Space < Work || r.Space > Work {
				return r, id, err
			}
		} else if k.Space > Work || err == nil && r.Space < Work {
			return r, id, err
		}
	}
	const query = "SELECT k,attr,object,size,digest FROM facts LEFT JOIN objects ON object=id WHERE gen=? AND "
	suffix := "k>=? ORDER BY k LIMIT 1"
	if strict {
		suffix = "k>? ORDER BY k LIMIT 1"
	}
	if backwards {
		suffix = "k<=? ORDER BY k DESC LIMIT 1"
	}
	row, obj, workErr := scan(d.db.QueryRowContext(d.ctx, query+suffix, d.gen, k.bytes()))
	if workErr != io.EOF {
		return row, obj, workErr
	}
	if k.Space == Work {
		return d.packedRecord(k, strict, backwards)
	}
	return r, id, err
}

func (d directory) packedRecord(k Key, strict, backwards bool) (Record, int64, error) {
	var data []byte
	var err error
	key := k.bytes()
	if backwards {
		var p leaf
		p, err = d.load(key, false)
		if err == nil {
			pos := d.offset(p.data, key, true) - d.kind.width()
			if pos < 0 {
				return Record{}, 0, ErrCorrupt
			}
			data = p.data[pos:]
		}
	} else {
		data, err = d.rangeFrom(key, strict)
	}
	if err != nil {
		return Record{}, 0, err
	}
	return decodeIndexRecord(data)
}

func decodeIndexRecord(data []byte) (Record, int64, error) {
	var r Record
	if len(data) < recordWidth+8 {
		return r, 0, ErrCorrupt
	}
	n, err := binary.Decode(data, binary.BigEndian, &r)
	id := int64(binary.BigEndian.Uint64(data[recordWidth:]))
	if err != nil || n != recordWidth || !valid(r.Key, r.Attribute) || r.Size < 0 || id <= 0 {
		return Record{}, 0, ErrCorrupt
	}
	return r, id, nil
}

func reverseKey(id int64, k Key) []byte {
	return append(binary.BigEndian.AppendUint64(nil, uint64(id)), k.bytes()...)
}

func (d directory) first(id int64) (Key, error) {
	raw, err := d.rangeFrom(reverseKey(id, Key{}), false)
	if err != nil {
		return Key{}, err
	}
	if int64(binary.BigEndian.Uint64(raw)) != id {
		return Key{}, io.EOF
	}
	var k Key
	_, err = binary.Decode(raw[8:], binary.BigEndian, &k)
	return k, err
}

func (d directory) save(data []byte) error {
	digest := sha256.Sum256(data)
	var page int64
	if err := d.db.QueryRowContext(d.ctx, "INSERT INTO index_pages(data,digest) VALUES(?,?) RETURNING id", data, digest[:]).Scan(&page); err != nil {
		return err
	}
	lo := data[:d.kind.prefix()]
	if cache := d.cache(); cache != nil {
		cache.remember(d, leaf{lo, data})
	}
	_, err := d.db.ExecContext(d.ctx, "INSERT INTO directory VALUES(?,?,?,?)", d.gen, d.kind, lo, page)
	return err
}

func (d directory) drop(lo []byte) error {
	if cache := d.cache(); cache != nil {
		for i := range cache.pages {
			page := &cache.pages[i]
			if page.gen == d.gen && page.kind == d.kind && bytes.Equal(page.lo, lo) {
				page.leaf = leaf{}
			}
		}
	}
	_, err := d.db.ExecContext(d.ctx, "DELETE FROM directory WHERE gen=? AND kind=? AND lo=?", d.gen, d.kind, lo)
	return err
}

// Keep every non-final leaf at least a third full. This puts a bound on
// directory and hashing work in terms of logical rows, independent of
// insertion order, deletion history and physical object numbering.
func (d directory) replace(row []byte, remove bool) error {
	width := d.kind.width()
	key := row[:d.kind.prefix()]
	p, err := d.load(key, false)
	if err == io.EOF {
		p, err = d.load([]byte{}, true)
	}
	if err != nil && err != io.EOF {
		return err
	}
	if len(p.data) > 0 {
		if err := d.drop(p.lo); err != nil {
			return err
		}
	}
	pos := d.offset(p.data, key, false)
	exists := pos < len(p.data) && bytes.Equal(p.data[pos:pos+len(key)], key)
	if remove && !exists {
		return ErrCorrupt
	}
	data := make([]byte, 0, len(p.data)+width)
	data = append(data, p.data[:pos]...)
	if !remove {
		data = append(data, row...)
	}
	if exists {
		pos += width
	}
	data = append(data, p.data[pos:]...)
	if len(data) < minLeaf*width && remove {
		next, err := d.load(p.lo, true)
		if err != nil && err != io.EOF {
			return err
		}
		if err == nil {
			if err := d.drop(next.lo); err != nil {
				return err
			}
			data = append(data, next.data...)
		}
	}
	if len(data) == 0 {
		return nil
	}
	if len(data) > leafCapacity*width {
		split := len(data) / width / 2 * width
		if err := d.save(data[:split]); err != nil {
			return err
		}
		data = data[split:]
	}
	return d.save(data)
}

func (b *Batch) indexEdit(k Key, attr, object int64) error {
	d := directory{b.ctx, b.sql(), b.id, primary}
	owners := directory{b.ctx, b.sql(), b.id, reverse}
	old, previous, err := d.record(k, false, false)
	if err != nil && err != io.EOF {
		return err
	}
	var delta int64
	if err == nil && old.Key == k {
		if previous == object && old.Attribute == attr {
			// bind still records the logical effect. Both indexes are current.
			return nil
		}
		if err := owners.replace(reverseKey(previous, k), true); err != nil {
			return err
		}
		if _, err := owners.first(previous); err == io.EOF {
			delta -= old.Size
		} else if err != nil {
			return err
		}
	}
	row := k.bytes()
	if object != 0 {
		var size int64
		var digest []byte
		if err := b.sql().QueryRowContext(b.ctx, "SELECT size,digest FROM objects WHERE id=?", object).Scan(&size, &digest); err != nil {
			return err
		}
		if size < 0 || len(digest) != 32 {
			return ErrCorrupt
		}
		if _, err := owners.first(object); err == io.EOF {
			delta += size
		} else if err != nil {
			return err
		}
		if err := owners.replace(reverseKey(object, k), false); err != nil {
			return err
		}
		row = binary.BigEndian.AppendUint64(row, uint64(attr))
		row = binary.BigEndian.AppendUint64(row, uint64(size))
		row = append(row, digest...)
		row = binary.BigEndian.AppendUint64(row, uint64(object))
	}
	if err := d.replace(row, object == 0); err != nil {
		return err
	}
	if _, err := b.sql().ExecContext(b.ctx, "UPDATE indexed SET payload=payload+? WHERE gen=?", delta, b.id); err != nil {
		return err
	}
	_, err = b.sql().ExecContext(b.ctx, "INSERT OR IGNORE INTO changed_keys VALUES(?,?)", b.id, k.bytes())
	return err
}

// Logical batch sizes are independent of physical leaf boundaries.
// Even the least dense index fits 2*(2048/minLeaf+1) directory entries.
// Sealing reads at most 50 primary pages per 2048 canonical records.
const (
	indexBatch    = 2048
	verifyChanges = sealed + 1
	newGeneration = "INSERT INTO generations(id) SELECT max(0,coalesce(max(id),0))+1 FROM generations RETURNING id"
)

func (c *checkpoint) cloneDirectory(tx *sql.Tx) error {
	if c.Seal.Steps == 0 {
		var payload int64
		if err := tx.QueryRow("SELECT payload FROM indexed WHERE gen=?", c.BaseID).Scan(&payload); err != nil {
			return err
		}
		if _, err := tx.Exec("INSERT INTO indexed VALUES(?,?)", c.Generation, payload); err != nil {
			return err
		}
	}
	var kind int
	lo := []byte{}
	err := tx.QueryRow("SELECT kind,lo FROM directory WHERE gen=? ORDER BY kind DESC,lo DESC LIMIT 1", c.Generation).Scan(&kind, &lo)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	result, err := tx.Exec(`INSERT INTO directory SELECT ?,kind,lo,page FROM directory
 WHERE gen=? AND (kind,lo)>(?,?) ORDER BY kind,lo LIMIT 128`, c.Generation, c.BaseID, kind, lo)
	if err != nil {
		return err
	}
	if c.Seal.Steps >= uint64(c.Binding.Base.Count)/indexBatch {
		n, err := result.RowsAffected()
		if err != nil || n == 128 {
			return errors.Join(err, ErrCorrupt)
		}
		c.Phase = execute
	}
	return nil
}

// Only the final, first reference to a newly created object needs a
// durable byte check. Interrupted scans keep the key until completion.
func (c *checkpoint) verifyEdits(ctx context.Context, work *stepTx) error {
	v := View{ctx: ctx, gen: generation{id: c.Generation}, step: work}
	for range 8 {
		var raw []byte
		err := work.QueryRowContext(ctx, "SELECT k FROM changed_keys WHERE gen=? ORDER BY k LIMIT 1", c.Generation).Scan(&raw)
		if errors.Is(err, sql.ErrNoRows) {
			var pending bool
			if err := work.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM facts WHERE gen=?)", c.Generation).Scan(&pending); err != nil {
				return err
			}
			if pending {
				return ErrCorrupt
			}
			var payload int64
			if err := work.QueryRowContext(ctx, "SELECT payload FROM indexed WHERE gen=?", c.Generation).Scan(&payload); err != nil {
				return err
			}
			if payload < 0 || payload > c.Remaining {
				return ErrBusy
			}
			c.Remaining -= payload
			c.Phase = measureRoot
			return nil
		}
		if err != nil {
			return err
		}
		var k Key
		if _, err := binary.Decode(raw, binary.BigEndian, &k); err != nil {
			return err
		}
		_, id, err := v.lookup(k)
		if err != nil && err != io.EOF {
			return err
		}
		if err == nil {
			first, err := firstKey(ctx, work, c.Generation, id)
			if err != nil {
				return err
			}
			if first == k {
				_, err := (directory{ctx, work, c.BaseID, reverse}).first(id)
				if err != nil && err != io.EOF {
					return err
				}
				if err == io.EOF {
					if work.pages == 0 {
						return nil
					}
					if err := v.copyValue(k, io.Discard, &c.Cursor.Scan.ValueScan); err != nil {
						return err
					}
					if c.Cursor.Scan.Offset != 0 {
						return nil
					}
				}
			}
		}
		if _, err := work.ExecContext(ctx, "DELETE FROM changed_keys WHERE gen=? AND k=?", c.Generation, raw); err != nil {
			return err
		}
	}
	return nil
}

func (c *checkpoint) hashIndex(ctx context.Context, work *stepTx) error {
	h, err := c.Hash.resume()
	if err != nil {
		return err
	}
	root := &c.Seal.Root
	after := c.After.bytes()
	rows, err := work.QueryContext(ctx, `SELECT lo,data,digest FROM directory JOIN index_pages ON page=id
  WHERE gen=? AND kind=0 AND lo>=coalesce(
   (SELECT lo FROM directory WHERE gen=? AND kind=0 AND lo<=? ORDER BY lo DESC LIMIT 1),x'')
  ORDER BY lo LIMIT 52`, c.Generation, c.Generation, after)
	if err != nil {
		return err
	}
	defer rows.Close()
	left := indexBatch
	for rows.Next() {
		var p leaf
		var digest []byte
		if err := rows.Scan(&p.lo, &p.data, &digest); err != nil {
			return err
		}
		if !p.valid(primary, digest) {
			return ErrCorrupt
		}
		if err := work.charge(int64(len(p.data)), false); err != nil {
			return err
		}
		data := p.data
		if bytes.Compare(p.lo, after) <= 0 {
			data = data[(directory{kind: primary}).offset(data, after, true):]
		}
		n := min(left, len(data)/primary.width())
		if n == 0 {
			continue
		}
		if _, err := binary.Decode(data[(n-1)*primary.width():], binary.BigEndian, &c.After); err != nil {
			return err
		}
		for range n {
			size := int64(binary.BigEndian.Uint64(data[keyWidth+8:]))
			if size < 0 || size > math.MaxInt64-root.Bytes {
				return ErrCorrupt
			}
			root.Bytes += size
			root.Count++
			h.Write(data[:recordWidth])
			data = data[primary.width():]
		}
		left -= n
		c.Remaining -= int64(n * binary.Size(snapshotRecord{}))
		if left == 0 {
			return c.Hash.save(h)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	root.Digest = [32]byte(h.Sum(nil))
	c.Phase = sealed
	return nil
}
