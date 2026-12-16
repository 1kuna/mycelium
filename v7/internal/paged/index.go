package paged

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sort"
)

// Negative generation IDs address packed indexes. Positive IDs keep
// the legacy facts layout for seeds, snapshot installs and replay.
// The directory belongs to a generation. Leaves are immutable and shared
// until an edit replaces one. The reverse order finds the first key using
// an object without walking earlier generations or all of its aliases.
const indexSchema = `
CREATE TABLE IF NOT EXISTS index_pages(
 id INTEGER PRIMARY KEY, owner INTEGER NOT NULL, data BLOB NOT NULL CHECK(length(data) BETWEEN 1 AND 65536), digest BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS directory(
 gen INTEGER NOT NULL, kind INTEGER NOT NULL, ref BLOB NOT NULL,
 PRIMARY KEY(gen,kind)) WITHOUT ROWID;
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
					return leaf{}, fmt.Errorf("%w: step operations exhausted", ErrBusy)
				}
				return page.leaf, nil
			}
		}
	}
	p, err := d.find(key, next)
	if err == nil && cache != nil {
		cache.remember(d, p)
	}
	return p, err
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
		if err := owners.edit(reverseKey(previous, k), true); err != nil {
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
		if err := owners.edit(reverseKey(object, k), false); err != nil {
			return err
		}
		row = binary.BigEndian.AppendUint64(row, uint64(attr))
		row = binary.BigEndian.AppendUint64(row, uint64(size))
		row = append(row, digest...)
		row = binary.BigEndian.AppendUint64(row, uint64(object))
	}
	if err := d.edit(row, object == 0); err != nil {
		return err
	}
	if _, err := b.sql().ExecContext(b.ctx, "UPDATE indexed SET payload=payload+? WHERE gen=?", delta, b.id); err != nil {
		return err
	}
	if b.compact {
		return nil // The shadow installs only an independently verified root.
	}
	if b.seed != nil {
		_, err := b.seed.Exec("INSERT OR REPLACE INTO seed_edits VALUES(?,?)", k.bytes(), b.seedSequence)
		return err
	}
	_, err = b.sql().ExecContext(b.ctx, "INSERT OR IGNORE INTO changed_keys VALUES(?,?)", b.id, k.bytes())
	return err
}

const (
	verifyChanges = sealed + 1
	newGeneration = "INSERT INTO generations(id) SELECT max(0,coalesce(max(id),0))+1 FROM generations RETURNING id"
)

func (c *checkpoint) cloneDirectory(tx *sql.Tx) error {
	if _, err := tx.Exec("INSERT INTO indexed SELECT ?,payload FROM indexed WHERE gen=?", c.Generation, c.BaseID); err != nil {
		return err
	}
	result, err := tx.Exec("INSERT INTO directory SELECT ?,kind,ref FROM directory WHERE gen=?", c.Generation, c.BaseID)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 2 {
		return ErrCorrupt
	}
	c.Phase = execute
	return nil
}

// Only the final, first reference to a newly created object needs a
// durable byte check. Interrupted scans keep the key until completion.
func (c *checkpoint) verifyEdits(ctx context.Context, work *stepTx) error {
	v := View{ctx: ctx, gen: generation{id: c.Generation}, step: work}
	for range 8 {
		var raw []byte
		err := work.QueryRowContext(ctx, "SELECT k FROM changed_keys WHERE gen=? AND k>? ORDER BY k LIMIT 1", c.Generation, c.After.bytes()).Scan(&raw)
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
				return busy("index snapshot space exhausted")
			}
			c.Remaining -= payload
			c.After = Key{}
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
		c.After = k
	}
	return nil
}

func (c *checkpoint) hashIndex(ctx context.Context, work *stepTx) error {
	p, err := (directory{ctx, work, c.Generation, primary}).root()
	if err != nil {
		return err
	}
	root := &c.Seal.Root
	root.Digest, root.Count, root.Bytes = p.Hash, p.Count, p.Bytes
	size := int64(binary.Size(snapshotRecord{}))
	if root.Count < 0 || root.Count > c.Remaining/size {
		return busy("index snapshot space exhausted")
	}
	c.Remaining -= root.Count * size
	c.Phase = sealed
	return nil
}
