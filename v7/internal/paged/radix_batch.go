package paged

import (
	"context"
	"encoding/binary"
)

// A step often writes several columns in one leaf and updates the same
// ancestors on every edit. Keep the private paths in memory until the
// checkpoint. Only their final versions are hashed and written. Negative
// page numbers exist solely inside this transaction.
type radixBatch struct {
	gen   int64
	roots [2]*pageRef
	pages map[int64]radixPage
	next  int64
	bytes int
}

type radixPage struct {
	data     []byte
	children []pageRef
}

func (d directory) batch() *radixBatch {
	if step, ok := d.db.(*stepTx); ok && step.radix != nil && step.radix.gen == d.gen {
		return step.radix
	}
	return nil
}

func (d directory) readPage(p pageRef) (radixPage, error) {
	b := d.batch()
	if b != nil {
		if node, ok := b.pages[p.ID]; ok {
			return node, nil
		}
	}
	if p.ID <= 0 {
		return radixPage{}, ErrCorrupt
	}
	shared, fill := d.sharedPages()
	var epoch uint64
	if shared != nil {
		node, at, ok := shared.get(p.ID)
		if ok {
			if step, isStep := d.db.(*stepTx); isStep {
				if err := step.spend(); err != nil {
					return radixPage{}, err
				}
			}
			if b != nil && b.bytes < 4<<20 {
				b.remember(p.ID, node)
			}
			return node, nil
		}
		epoch = at
	}
	data, err := d.page(p)
	if err != nil {
		return radixPage{}, err
	}
	node := radixPage{data: data}
	if p.Branch {
		node.children, err = children(data)
		if err != nil {
			return radixPage{}, err
		}
		node.data = nil
	}
	if fill {
		shared.put(p.ID, epoch, node)
	}
	if b != nil && b.bytes < 4<<20 {
		b.remember(p.ID, node)
	}
	return node, nil
}

func (b *radixBatch) remember(id int64, node radixPage) {
	if b.pages == nil {
		b.pages = make(map[int64]radixPage)
	}
	b.pages[id] = node
	b.bytes += node.size()
}

// Include alignment and the map entry, in addition to backing arrays.
func (p radixPage) size() int {
	const alignedRefSize = 144
	return cap(p.data) + cap(p.children)*alignedRefSize + 128
}

func (d directory) stagePage(data []byte, refs []pageRef) (pageRef, error) {
	b := d.batch()
	if b == nil {
		return d.writePage(data, refs)
	}
	b.next--
	ref := pageRef{ID: b.next, Branch: refs != nil}
	if ref.Branch {
		ref.Low, ref.High = refs[0].Low, refs[len(refs)-1].High
	} else {
		prefix := d.kind.prefix()
		copy(ref.Low[:], data[:prefix])
		copy(ref.High[:], data[len(data)-d.kind.width():][:prefix])
	}
	b.remember(ref.ID, radixPage{data, refs})
	return ref, nil
}

func (d directory) materialize(b *radixBatch, p pageRef) (pageRef, error) {
	if p.ID >= 0 {
		return p, nil
	}
	node, ok := b.pages[p.ID]
	if !ok {
		return pageRef{}, ErrCorrupt
	}
	for i, child := range node.children {
		next, err := d.materialize(b, child)
		if err != nil {
			return pageRef{}, err
		}
		node.children[i] = next
	}
	return d.writePage(node.data, node.children)
}

func (work *stepTx) flushRadix(ctx context.Context) error {
	b := work.radix
	if b == nil {
		return nil
	}
	for kind, ref := range b.roots {
		if ref == nil {
			continue
		}
		d := directory{ctx, work, b.gen, ordering(kind)}
		p, err := d.materialize(b, *ref)
		if err != nil {
			return err
		}
		if err := d.setRoot(p); err != nil {
			return err
		}
	}
	*b = radixBatch{gen: b.gen}
	return nil
}

func (d directory) setRoot(ref pageRef) error {
	raw, err := binary.Append(nil, binary.BigEndian, ref)
	if err != nil {
		return err
	}
	_, err = d.db.ExecContext(d.ctx, "UPDATE directory SET ref=? WHERE gen=? AND kind=?", raw, d.gen, d.kind)
	return err
}
