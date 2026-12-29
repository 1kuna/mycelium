package store

import "encoding/json"

// TrimLogPrefix replaces the last removed row at its original sequence with
// the gap notice. Existing readers pick it up if they missed any of the cut
// range. Its absolute stream offset and the offsets of retained rows stand.
func (t *Tx) TrimLogPrefix(job string, first, last int64, note LogRow) error {
	if !t.write {
		return errReadOnly
	}
	data, err := json.Marshal(note)
	if err != nil {
		return err
	}
	if _, err := t.Expire(Logs,
		"job=? AND n>=? AND n<? AND json_extract(data,'$.attempt')=? AND json_extract(data,'$.tail') IS NULL",
		job, first, last, note.Attempt); err != nil {
		return err
	}
	_, err = t.affected("UPDATE logs SET data=? WHERE job=? AND n=?", data, job, last)
	return err
}
