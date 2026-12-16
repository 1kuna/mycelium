package store

import (
	"io"
	"mycelium/v7/internal/paged"
)

// ProjectionTableUsage groups SQL cells and secondary aliases by source
// table. Each index alias shares the value of its column.
func ProjectionTableUsage(v *paged.View, visit func(table string, cells, indexes paged.Usage)) error {
	for i, table := range sourceTables {
		owner := uint64(i + 1)
		cells, err := v.PrefixUsage(paged.Column, owner, owner)
		if err != nil {
			return err
		}
		indexes, err := v.PrefixUsage(paged.Lookup, owner<<8, owner<<8|255)
		if err != nil {
			return err
		}
		visit(table, cells, indexes)
	}
	return nil
}

// ProjectionRowUsage measures the cells and secondary entries retired with
// a row. The aliases share each indexed cell's value.
func ProjectionRowUsage(v *paged.View, table string, row int64) (cells, indexes paged.Usage, err error) {
	for col := range sourceColumns(table) {
		key := columnKey(table, row, col)
		record, e := v.Seek(key)
		if e != nil && e != io.EOF {
			return cells, indexes, e
		}
		if record.Key == key {
			cells.Add(paged.Usage{Keys: 1, ValueBytes: record.Size})
			if indexed(table, col) {
				indexes.Keys++
			}
		}
	}
	return cells, indexes, nil
}
