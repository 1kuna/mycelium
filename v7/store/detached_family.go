package store

import (
	"bytes"
	"encoding/json"
	"io"
	"slices"

	"mycelium/v7/internal/paged"
)

// DetachingFamily is the single published family whose live rows are being
// retired. Its immutable row list is a visibility fence before any row moves.
var DetachingFamily = paged.Key{Space: paged.Maintenance, Owner: ^uint64(0) - 1}

type DetachingRows struct {
	Jobs []int64
	Next int
}

func ReadDetachingRows(v *paged.View) (DetachingRows, error) {
	value, err := v.Memo(DetachingFamily, func() (any, error) {
		var rows DetachingRows
		r, err := v.Seek(DetachingFamily)
		if err == io.EOF || err == nil && r.Key != DetachingFamily {
			return rows, nil
		}
		if err != nil {
			return nil, err
		}
		var raw bytes.Buffer
		if err := v.CopyStructured(DetachingFamily, &raw); err != nil {
			return nil, err
		}
		err = json.Unmarshal(raw.Bytes(), &rows)
		if err == nil && (rows.Next < 0 || rows.Next > len(rows.Jobs) || !slices.IsSorted(rows.Jobs)) {
			err = paged.ErrCorrupt
		}
		return rows, err
	})
	if err != nil {
		return DetachingRows{}, err
	}
	return value.(DetachingRows), nil
}

func VisibleJobRow(v *paged.View, row int64) (bool, error) {
	rows, err := ReadDetachingRows(v)
	_, detached := slices.BinarySearch(rows.Jobs, row)
	return !detached, err
}
