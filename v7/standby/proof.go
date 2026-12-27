package standby

import (
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"os"

	"mycelium/v7/localfs"
	"mycelium/v7/store"
)

// A machine may use its name, and vote, only if it can prove that its log holds
// all it ever confirmed and every vote it gave. The name is in the log too.
//
// Each change of the log counts one up, and the same transaction writes a record
// of what the log then is. The record goes to a file outside the log's folder
// too, and only when that is on disk does the change count as done, so nothing
// that another machine heard of is missing there. A crash can leave the file one
// change behind the log. A log that is behind the file has lost something.
type record struct {
	Count      uint64 // of changes
	Last, Term uint64 // the newest entry, or 0
	Stable     uint32 // checksum of the votes and all else that isn't an entry
}

var (
	recordKey = []byte("Record")
	nameKey   = []byte("Name")
)

const (
	recordSize = 32
	slotSize   = 4096 // so that a write cut short harms one of the two slots
)

func (r record) encode() []byte {
	b := make([]byte, 0, recordSize)
	for _, v := range []uint64{r.Count, r.Last, r.Term} {
		b = binary.LittleEndian.AppendUint64(b, v)
	}
	b = binary.LittleEndian.AppendUint32(b, r.Stable)
	return binary.LittleEndian.AppendUint32(b, pageSum(b))
}

func decodeRecord(b []byte) (r record, ok bool) {
	if len(b) != recordSize || pageSum(b[:28]) != binary.LittleEndian.Uint32(b[28:]) {
		return r, false
	}
	at := func(i int) uint64 { return binary.LittleEndian.Uint64(b[i:]) }
	return record{at(0), at(8), at(16), binary.LittleEndian.Uint32(b[24:])}, true
}

// recordOf reads what the log is, all but the count.
func recordOf(db interface {
	Query(string, ...any) (*sql.Rows, error)
	QueryRow(string, ...any) *sql.Row
}) (r record, err error) {
	err = db.QueryRow("SELECT i, term FROM log ORDER BY i DESC LIMIT 1").Scan(&r.Last, &r.Term)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return r, misread(err)
	}
	rows, err := db.Query("SELECT k, v FROM stable WHERE k<>? ORDER BY k", recordKey)
	if err != nil {
		return r, err
	}
	defer rows.Close()
	var all []byte
	for rows.Next() {
		var k, v []byte
		if err := rows.Scan(&k, &v); err != nil {
			return r, misread(err)
		}
		for _, x := range [][]byte{k, v} {
			all = append(binary.LittleEndian.AppendUint32(all, uint32(len(x))), x...)
		}
	}
	r.Stable = pageSum(all)
	return r, rows.Err()
}

// proof is the file with the record. Its two slots are written in turn, so one
// of them is always whole.
type proof struct {
	f    *os.File
	next int64 // the slot that isn't the newest
}

func (p *proof) write(r record) error {
	if _, err := p.f.WriteAt(r.encode(), p.next*slotSize); err != nil {
		return err
	}
	if err := p.f.Sync(); err != nil {
		return err
	}
	p.next = 1 - p.next
	return nil
}

func newProof(path string, r record) (*proof, error) {
	b := make([]byte, slotSize+recordSize)
	copy(b, r.encode())
	copy(b[slotSize:], r.encode())
	if err := localfs.WriteDurable(path, b); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	return &proof{f: f}, err
}

// openProof returns the newest record. torn says that the other slot is no
// record: a crash cut that write short, after the log had made its change.
func openProof(path string) (p *proof, newest record, torn bool, err error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, newest, false, err
	}
	p = &proof{f: f}
	whole := 0
	for slot := range int64(2) {
		b := make([]byte, recordSize)
		n, _ := f.ReadAt(b, slot*slotSize)
		if r, ok := decodeRecord(b[:n]); ok {
			if whole++; whole == 1 || r.Count > newest.Count {
				newest, p.next = r, 1-slot
			}
		}
	}
	if whole == 0 {
		return nil, newest, false, errors.Join(fmt.Errorf("%w: %s is not what the queue wrote there", store.ErrCorrupt, path), f.Close())
	}
	return p, newest, whole == 1, nil
}

// proven opens the proof and holds the log to it. first says that the log is
// from a version that kept none, and has none yet.
func (l *raftLog) proven(path string) (first bool, err error) {
	raw, err := l.Get(recordKey)
	if err != nil {
		return false, err
	}
	var sound string
	if err := l.db.QueryRow("PRAGMA quick_check(1)").Scan(&sound); err != nil {
		return false, misread(err)
	} else if sound != "ok" { // or a later change would meet it, at every start again
		return false, fmt.Errorf("%w: the log: %s", store.ErrCorrupt, sound)
	}
	is, err := recordOf(l.db)
	if err != nil {
		return false, err
	}
	p, newest, torn, err := openProof(path)
	if errors.Is(err, os.ErrNotExist) {
		if raw == nil {
			if term, err := l.Get([]byte("CurrentTerm")); err != nil || term != nil {
				return err == nil, err
			}
		}
		err = fmt.Errorf("%w: %s is missing, so nothing shows that the log is whole", store.ErrCorrupt, path)
	}
	if err != nil {
		return false, err
	}
	l.proof = p
	said, ok := decodeRecord(raw)
	is.Count = said.Count
	if raw == nil && newest.Count == 1 { // a crash came before the log had its first record
		is.Count, said, ok = 1, newest, true
	}
	switch {
	case !ok || is != said:
		err = errors.New("the log is not what the queue left")
	case said.Count < newest.Count, said.Count == newest.Count && (torn || said != newest):
		err = fmt.Errorf("the log ends with change %d, and this machine had made change %d", said.Count, newest.Count)
	default:
		l.now = said
		return false, nil
	}
	return false, fmt.Errorf("%w: %w", store.ErrCorrupt, err)
}

// begin starts to keep a proof, for the machine with this name.
func (l *raftLog) begin(path, name string) (err error) {
	if _, err := l.db.Exec("INSERT OR REPLACE INTO stable VALUES(?,?)", nameKey, []byte(name)); err != nil {
		return err
	}
	if l.now, err = recordOf(l.db); err != nil {
		return err
	}
	l.now.Count = 1
	if l.proof, err = newProof(path, l.now); err != nil {
		return err
	}
	if _, err = l.db.Exec("INSERT OR REPLACE INTO stable VALUES(?,?)", recordKey, l.now.encode()); err != nil {
		return err
	}
	_, err = l.db.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
	return err
}

// change makes one change of the log, and returns once it is on disk and proven.
func (l *raftLog) change(do func(*sql.Tx) error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.proof == nil {
		orEnd(errors.New("this log is only open to be read"))
	}
	tx, err := l.db.Begin()
	orEnd(err)
	orEnd(do(tx))
	now, err := recordOf(tx)
	orEnd(err)
	now.Count = l.now.Count + 1
	_, err = tx.Exec("INSERT OR REPLACE INTO stable VALUES(?,?)", recordKey, now.encode())
	orEnd(err)
	orEnd(tx.Commit())
	l.now = now
	orEnd(l.proof.write(now))
}

// orEnd is the one answer to a write that fails while a member takes part: the
// process ends. Raft doesn't expect that a change fails, so it would go on with
// what isn't here, or without what the next start finds here. That start sorts
// it out, as after any crash, and until then the others go on without this
// machine. Only what nothing relies on may fail and be told.
func orEnd(err error) {
	if err != nil {
		log.Fatalf("standby: %v", err)
	}
}
