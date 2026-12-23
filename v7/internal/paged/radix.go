package paged

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"math"
	"slices"
	"sort"
)

// A branch dispatches on the first differing nibble. Its children
// represent disjoint key prefixes, so the binary Merkle fold is identical
// to streaming every logical row. Local IDs never participate in that fold.
type pageRef struct {
	ID, Count, Bytes int64
	Low, High        [8 + keyWidth]byte
	Hash             [32]byte
	Branch           bool
}

func digit(key []byte, at int) byte {
	if at%2 == 0 {
		return key[at/2] >> 4
	}
	return key[at/2] & 15
}

func (d directory) root() (pageRef, error) {
	if b := d.batch(); b != nil && b.roots[d.kind] != nil {
		return *b.roots[d.kind], nil
	}
	var raw []byte
	var p pageRef
	err := d.db.QueryRowContext(d.ctx, "SELECT ref FROM directory WHERE gen=? AND kind=?", d.gen, d.kind).Scan(&raw)
	if err != nil {
		return p, err
	}
	if _, err = binary.Decode(raw, binary.BigEndian, &p); err != nil {
		return p, ErrCorrupt
	}
	return p, nil
}

func (d directory) page(p pageRef) ([]byte, error) {
	var data, digest []byte
	if err := d.db.QueryRowContext(d.ctx, "SELECT data,digest FROM index_pages WHERE id=?", p.ID).Scan(&data, &digest); err != nil {
		return nil, err
	}
	if len(digest) != 32 || sha256.Sum256(data) != [32]byte(digest) {
		return nil, ErrCorrupt
	}
	return data, nil
}

func children(data []byte) ([]pageRef, error) {
	n := len(data) / binary.Size(pageRef{})
	if n < 2 || n > 16 || n*binary.Size(pageRef{}) != len(data) {
		return nil, ErrCorrupt
	}
	refs := make([]pageRef, n)
	_, err := binary.Decode(data, binary.BigEndian, refs)
	return refs, err
}

func (d directory) find(key []byte, next bool) (leaf, error) {
	p, err := d.root()
	if err != nil {
		return leaf{}, err
	}
	prefix := d.kind.prefix()
	for depth := 0; p.ID != 0; depth++ {
		if depth > 2*prefix {
			return leaf{}, ErrCorrupt
		}
		node, err := d.readPage(p)
		if err != nil {
			return leaf{}, err
		}
		if !p.Branch {
			data := node.data
			l := leaf{p.Low[:prefix], data}
			if len(data)%d.kind.width() != 0 || len(data) < d.kind.width() || !bytes.Equal(data[:prefix], l.lo) {
				return leaf{}, ErrCorrupt
			}
			cmp := bytes.Compare(l.lo, key)
			if next && cmp <= 0 || !next && cmp > 0 {
				return leaf{}, io.EOF
			}
			return l, nil
		}
		refs := node.children
		// For a successor, descend to the first subtree containing a
		// greater key. A seek past a leaf always supplies its last key.
		i := sort.Search(len(refs), func(i int) bool {
			if next {
				return bytes.Compare(refs[i].High[:prefix], key) > 0
			}
			return bytes.Compare(refs[i].Low[:prefix], key) > 0
		})
		if !next {
			i--
		}
		if i < 0 || i == len(refs) {
			return leaf{}, io.EOF
		}
		p = refs[i]
	}
	return leaf{}, io.EOF
}

// RangeDigest folds complete immutable subtrees and reads only the two
// boundary paths. Unindexed seeds have no subtree summaries.
func (v *View) RangeDigest(first, last Key) ([32]byte, bool, error) {
	if v.gen.id >= 0 {
		return [32]byte{}, false, nil
	}
	var f frontier
	err := v.visitRange(first, last, func(p pageRef) {
		f.push(p.Low[:keyWidth], p.Hash)
	}, func(data []byte) error {
		f.push(data[:keyWidth], sha256.Sum256(data[:recordWidth]))
		return nil
	})
	if err != nil {
		return [32]byte{}, false, err
	}
	return f.sum(), true, nil
}

func (v *View) visitRange(first, last Key, subtree func(pageRef), record func([]byte) error) error {
	d := directory{v.ctx, v.sql(), v.gen.id, primary}
	root, err := d.root()
	if err != nil {
		return err
	}
	lo, hi := first.bytes(), last.bytes()
	var visit func(pageRef) error
	visit = func(p pageRef) error {
		if p.ID == 0 || bytes.Compare(p.High[:keyWidth], lo) < 0 || bytes.Compare(p.Low[:keyWidth], hi) > 0 {
			return nil
		}
		if bytes.Compare(p.Low[:keyWidth], lo) >= 0 && bytes.Compare(p.High[:keyWidth], hi) <= 0 {
			subtree(p)
			return nil
		}
		node, err := d.readPage(p)
		if err != nil {
			return err
		}
		for _, child := range node.children {
			if err := visit(child); err != nil {
				return err
			}
		}
		for data := node.data; len(data) > 0; data = data[primary.width():] {
			if len(data) < primary.width() {
				return ErrCorrupt
			}
			key := data[:keyWidth]
			if bytes.Compare(key, lo) >= 0 && bytes.Compare(key, hi) <= 0 {
				if err := record(data); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return visit(root)
}

func (d directory) save(data []byte) error { return d.edit(data, false) }

func (d directory) edit(data []byte, remove bool) error {
	root, err := d.root()
	if err != nil {
		return err
	}
	ref, err := d.rewrite(root, data, remove)
	if err != nil {
		return err
	}
	if cache := d.cache(); cache != nil {
		for i := range cache.pages {
			entry := &cache.pages[i]
			if entry.gen == d.gen && entry.kind == d.kind {
				entry.leaf = leaf{}
			}
		}
	}
	if b := d.batch(); b != nil {
		b.roots[d.kind] = &ref
		if b.bytes >= 8<<20 {
			return d.db.(*stepTx).flushRadix(d.ctx)
		}
		return nil
	}
	return d.setRoot(ref)
}

// Only pages created by this private generation can be discarded here.
// Older pages may still be reachable from another root or a read pin.
func (d directory) discard(p pageRef) error {
	if b := d.batch(); b != nil {
		if page, ok := b.pages[p.ID]; ok {
			b.bytes -= page.size()
			delete(b.pages, p.ID)
		}
		if p.ID < 0 {
			return nil
		}
	}
	if p.ID == 0 {
		return nil
	}
	// The collector may have captured this private directory between
	// checkpoints. Leave its old path intact until that sweep finishes.
	if work, ok := d.db.(*stepTx); ok && p.ID < work.frozenPages {
		return nil
	}
	res, err := d.db.ExecContext(d.ctx, "DELETE FROM index_pages WHERE id=? AND owner=?", p.ID, d.gen)
	if err != nil {
		return err
	}
	// Only this unpublished generation reads its own pages, so none is
	// cached; drop it anyway because its ID can now be reused.
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if shared, _ := d.sharedPages(); n > 0 && shared != nil {
		shared.drop(p.ID)
	}
	return nil
}

func (d directory) rewrite(p pageRef, edits []byte, remove bool) (pageRef, error) {
	width, prefix := d.kind.width(), d.kind.prefix()
	if len(edits) == 0 {
		return p, nil
	}
	var refs []pageRef
	var node radixPage
	if p.ID != 0 {
		var err error
		node, err = d.readPage(p)
		if err != nil {
			return pageRef{}, err
		}
	}
	if !p.Branch {
		data := node.data
		if len(data)%width != 0 {
			return pageRef{}, ErrCorrupt
		}
		pos := d.offset(data, edits[:prefix], false)
		end := pos
		if pos < len(data) && bytes.Equal(data[pos:pos+prefix], edits[:prefix]) {
			end += width
		} else if remove {
			return pageRef{}, ErrCorrupt
		}
		if remove {
			edits = nil
		}
		// Readers share the page's bytes; edit a copy.
		data = slices.Replace(slices.Clone(data), pos, end, edits...)
		if err := d.discard(p); err != nil {
			return pageRef{}, err
		}
		if len(data) == 0 {
			return pageRef{}, nil
		}
		if len(data) <= leafCapacity*width {
			return d.stagePage(data, nil)
		}
		edits = data
	} else {
		// An insertion outside the compressed prefix needs a new parent.
		depth := commonBits(p.Low[:prefix], p.High[:prefix]) / 4
		if depth >= prefix*2 {
			return pageRef{}, ErrCorrupt
		}
		last := edits[max(0, len(edits)-width):]
		if min(commonBits(p.Low[:prefix], edits), commonBits(p.High[:prefix], last))/4 < depth {
			if remove {
				return pageRef{}, ErrCorrupt
			}
			refs = []pageRef{p}
		} else {
			refs := node.children
			if err := d.discard(p); err != nil {
				return pageRef{}, err
			}
			return d.partition(refs, edits, remove, depth)
		}
	}
	low, high := edits[:prefix], edits[len(edits)-width:][:prefix]
	if len(refs) > 0 {
		if bytes.Compare(p.Low[:prefix], low) < 0 {
			low = p.Low[:prefix]
		}
		if bytes.Compare(p.High[:prefix], high) > 0 {
			high = p.High[:prefix]
		}
	}
	depth := commonBits(low, high) / 4
	if depth >= prefix*2 {
		return pageRef{}, ErrCorrupt
	}
	return d.partition(refs, edits, false, depth)
}

func (d directory) partition(refs []pageRef, edits []byte, remove bool, depth int) (pageRef, error) {
	var out []pageRef
	for n := byte(0); n < 16; n++ {
		var child pageRef
		if len(refs) > 0 && digit(refs[0].Low[:], depth) == n {
			child, refs = refs[0], refs[1:]
		}
		run := 0
		for run < len(edits) && digit(edits[run:], depth) == n {
			run += min(len(edits)-run, d.kind.width())
		}
		if run > 0 {
			var err error
			child, err = d.rewrite(child, edits[:run], remove)
			if err != nil {
				return pageRef{}, err
			}
			edits = edits[run:]
		}
		if child.ID != 0 {
			out = append(out, child)
		}
	}
	if len(edits) != 0 || len(refs) != 0 || len(out) == 0 {
		return pageRef{}, ErrCorrupt
	}
	if len(out) == 1 {
		return out[0], nil
	}
	return d.stagePage(nil, out)
}

func (d directory) writePage(data []byte, refs []pageRef) (pageRef, error) {
	var p pageRef
	var f frontier
	if refs != nil {
		p.Branch = true
		p.Low, p.High = refs[0].Low, refs[len(refs)-1].High
		var past [8 + keyWidth]byte
		for _, r := range refs {
			if r.Count <= 0 || r.Count > math.MaxInt64-p.Count || r.Bytes < 0 || r.Bytes > math.MaxInt64-p.Bytes || (p.Count > 0 && bytes.Compare(past[:], r.Low[:]) >= 0) {
				return pageRef{}, ErrCorrupt
			}
			past = r.High
			p.Count += r.Count
			p.Bytes += r.Bytes
			if d.kind == primary {
				f.push(r.Low[:keyWidth], r.Hash)
			}
		}
		data, _ = binary.Append(nil, binary.BigEndian, refs)
	} else {
		width, prefix := d.kind.width(), d.kind.prefix()
		copy(p.Low[:], data[:prefix])
		copy(p.High[:], data[len(data)-width:][:prefix])
		p.Count = int64(len(data) / width)
		if d.kind == primary {
			for row := data; len(row) > 0; row = row[width:] {
				if f.Started && bytes.Compare(f.Last[:], row[:keyWidth]) >= 0 {
					return pageRef{}, ErrCorrupt
				}
				size := int64(binary.BigEndian.Uint64(row[keyWidth+8:]))
				if size < 0 || size > math.MaxInt64-p.Bytes {
					return pageRef{}, ErrCorrupt
				}
				p.Bytes += size
				f.push(row[:keyWidth], sha256.Sum256(row[:recordWidth]))
			}
		}
	}
	p.Hash = f.sum()
	digest := sha256.Sum256(data)
	err := d.db.QueryRowContext(d.ctx, "INSERT INTO index_pages(owner,data,digest) VALUES(?,?,?) RETURNING id", d.gen, data, digest[:]).Scan(&p.ID)
	return p, err
}
