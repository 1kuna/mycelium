package paged

import (
	"fmt"
	"math"
)

// Usage counts logical keys and referenced value bytes. Aliases count once
// per key. EntryBytes covers the packed primary and reverse leaf entries.
type Usage struct {
	Keys, ValueBytes int64
}

func (u Usage) EntryBytes() int64 {
	return u.Keys * int64(primary.width()+reverse.width())
}

func (u *Usage) Add(other Usage) {
	u.Keys += other.Keys
	u.ValueBytes += other.ValueBytes
}

func (v *View) PrefixUsage(space Space, firstOwner, lastOwner uint64) (Usage, error) {
	return v.RangeUsage(Key{Space: space, Owner: firstOwner}, Key{
		Space: space, Owner: lastOwner, Seq: math.MaxUint64, Ordinal: math.MaxUint64,
	})
}

// RangeUsage reads only boundary paths in the packed directory. A complete
// subtree already carries both totals, including for multi-page values.
func (v *View) RangeUsage(first, last Key) (Usage, error) {
	if v.gen.Count == 0 {
		return Usage{}, nil
	}
	if v.gen.id >= 0 {
		return Usage{}, fmt.Errorf("range usage requires a packed root: %w", ErrBase)
	}
	var usage Usage
	err := v.visitRange(first, last, func(p pageRef) {
		usage.Add(Usage{Keys: p.Count, ValueBytes: p.Bytes})
	}, func(data []byte) error {
		r, _, err := decodeIndexRecord(data)
		if err == nil {
			usage.Add(Usage{Keys: 1, ValueBytes: r.Size})
		}
		return err
	})
	return usage, err
}

// UniquePayloadBytes counts each physical value referenced by the packed
// root once, independent of how many logical keys share it.
func (v *View) UniquePayloadBytes() (int64, error) {
	if v.gen.Count == 0 {
		return 0, nil
	}
	var bytes int64
	err := v.sql().QueryRowContext(v.ctx, "SELECT payload FROM indexed WHERE gen=?", v.gen.id).Scan(&bytes)
	return bytes, err
}

// PageUsage samples SQLite's current file allocation in one short read.
// It includes all generations and is independent of the View's logical pin.
func (v *View) PageUsage() (pageSize, allocated, free int64, err error) {
	err = v.sql().QueryRowContext(v.ctx, "SELECT page_size,page_count,freelist_count FROM pragma_page_size,pragma_page_count,pragma_freelist_count").
		Scan(&pageSize, &allocated, &free)
	return
}
