package core

import (
	"errors"
	"fmt"

	"mycelium/v7/store"
)

var enoughLogTrim = errors.New("enough log output removed")

// keepRunningLog leaves a rolling end of the attempt's visible output. The
// newest row carries the accounting so an ordinary append reads only the
// previous row, including after a restart.
func keepRunningLog(tx *store.Tx, row, last *store.LogRow, limit int64) error {
	const attempt = "job=? AND json_extract(data,'$.attempt')=? AND json_extract(data,'$.tail') IS NULL"
	args := []any{row.Job, row.Attempt}
	state := store.LogRetention{}
	if last != nil {
		if last.Retention != nil {
			state = *last.Retention
		} else if last.End > 0 && last.End <= limit {
			// Older span rows already track how much output they cover.
			state.Bytes = last.End
		} else if err := tx.Scan(store.Logs, attempt+" ORDER BY n DESC", args, func(_ string, data []byte) error {
			var prior store.LogRow
			if err := unmarshal(data, &prior); err != nil {
				return err
			}
			if r := prior.Retention; r != nil { // an older queue appended after this
				state.Bytes, state.Removed, state.Through = state.Bytes+r.Bytes, r.Removed, r.Through
				return enoughLogTrim
			}
			state.Bytes += int64(len(prior.Contents()))
			return nil
		}); err != nil && !errors.Is(err, enoughLogTrim) {
			return err
		}
	}
	row.Retention = &state
	state.Bytes += int64(len(row.Contents()))
	if state.Bytes <= limit {
		return nil
	}

	first := state.Through
	var removed store.LogRow
	err := tx.Scan(store.Logs, attempt+" AND n>? ORDER BY n", append(args, first), func(n string, data []byte) error {
		if err := unmarshal(data, &removed); err != nil {
			return err
		}
		size := int64(len(removed.Contents()))
		state.Bytes -= size
		state.Removed += size
		state.Through = atoi64(n)
		if state.Bytes <= limit {
			return enoughLogTrim
		}
		return nil
	})
	if err != nil && !errors.Is(err, enoughLogTrim) {
		return err
	}
	if err == nil {
		// A legacy span can start beyond the bytes the queue actually has.
		state.Bytes = int64(len(row.Contents()))
	}
	if state.Through == first {
		return nil // keep even a single oversized legacy append
	}
	removed.Text = fmt.Sprintf("mycelium: %d bytes of earlier log output removed\n", state.Removed)
	removed.Raw, removed.Retention = nil, nil
	return tx.TrimLogPrefix(row.Job, first, state.Through, removed)
}

func logGapNote(bytes int64) string {
	return fmt.Sprintf("\nmycelium: %d bytes of log output skipped\n", bytes)
}
