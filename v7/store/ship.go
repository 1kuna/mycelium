package store

import (
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
)

// Shipping copies each commit's changed pages to the machines that stand by
// (#1176). The database itself then needs no sync: the next start makes another
// from the shipped pages, which a majority has synced.
type Shipping struct {
	// File is the database, made for this run alone. The log's own copy is
	// elsewhere, so nothing another program does to this one outlives the run.
	File string
	// Begin counts a commit before anyone can see it. The writer waits until it
	// has called ship, once, with the pages or with why they can't be told.
	Begin func() (ship func(Pages, error) error, err error)
	// Settle returns a wait for every commit begun so far to reach a majority.
	Settle func() (wait func() error)
	// Seal hides private work in the copies.
	Seal *Seal
}

// Pages are whole database pages as one or more commits left them.
type Pages struct {
	Size     uint32 // pages in the database after the commit
	PageSize uint32
	No       []uint32
	Data     []byte // len(No) pages
}

// walTail reads the frames SQLite appended to the WAL since the last read.
// Format: https://www.sqlite.org/fileformat2.html#walformat
type walTail struct {
	f        *os.File
	salt     [8]byte
	offset   int64
	s0, s1   uint32
	pageSize uint32
	order    binary.ByteOrder
}

func (w *walTail) sum(b []byte, s0, s1 uint32) (uint32, uint32) {
	if w.order == binary.LittleEndian {
		for ; len(b) >= 8; b = b[8:] {
			s0 += binary.LittleEndian.Uint32(b) + s1
			s1 += binary.LittleEndian.Uint32(b[4:]) + s0
		}
		return s0, s1
	}
	for ; len(b) >= 8; b = b[8:] {
		s0 += binary.BigEndian.Uint32(b) + s1
		s1 += binary.BigEndian.Uint32(b[4:]) + s0
	}
	return s0, s1
}

// next returns the pages of every commit after the last call. The caller
// holds the writer, so no commit lands meanwhile. The checksum chain tells a
// commit's frames from those a rolled back or earlier transaction left there.
func (w *walTail) next(path string) (p Pages, err error) {
	if w.f == nil {
		if w.f, err = os.Open(path + "-wal"); err != nil {
			return p, err
		}
	}
	var h [32]byte
	if _, err := w.f.ReadAt(h[:], 0); errors.Is(err, io.EOF) {
		return p, nil
	} else if err != nil {
		return p, err
	}
	if salt := [8]byte(h[16:24]); salt != w.salt || w.offset == 0 {
		w.order = binary.ByteOrder(binary.LittleEndian)
		if h[3]&1 == 1 {
			w.order = binary.BigEndian
		}
		w.salt, w.offset, w.pageSize = salt, 32, binary.BigEndian.Uint32(h[8:])
		if w.s0, w.s1 = w.sum(h[:24], 0, 0); w.s0 != binary.BigEndian.Uint32(h[24:]) || w.s1 != binary.BigEndian.Uint32(h[28:]) {
			return p, errors.New("store: the WAL header does not match its checksum")
		}
	}
	p.PageSize = w.pageSize
	at := map[uint32]int{}
	frame := make([]byte, 24+int(w.pageSize))
	offset, s0, s1 := w.offset, w.s0, w.s1
	var nos []uint32
	var data []byte
	for {
		if _, err := w.f.ReadAt(frame, offset); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return p, err
		}
		if [8]byte(frame[8:16]) != w.salt {
			break
		}
		s0, s1 = w.sum(frame[:8], s0, s1)
		s0, s1 = w.sum(frame[24:], s0, s1)
		if s0 != binary.BigEndian.Uint32(frame[16:]) || s1 != binary.BigEndian.Uint32(frame[20:]) {
			break
		}
		offset += int64(len(frame))
		no := binary.BigEndian.Uint32(frame)
		if i, ok := at[no]; ok {
			copy(data[i*int(w.pageSize):], frame[24:])
		} else {
			at[no] = len(nos)
			nos, data = append(nos, no), append(data, frame[24:]...)
		}
		if size := binary.BigEndian.Uint32(frame[4:]); size != 0 { // a commit ends here
			p.Size, p.No, p.Data = size, nos, data
			w.offset, w.s0, w.s1 = offset, s0, s1
		}
	}
	return p, nil
}

var errOutsider = errors.New("another program changed the queue's database while the queue ran; the next start drops that change")

func dataVersion(c interface {
	QueryRow(string, ...any) *sql.Row
}) (v int64, err error) {
	return v, c.QueryRow("PRAGMA data_version").Scan(&v)
}

// outsider refuses to go on once another program has changed a shipped
// database. SQLite may have reused the WAL since, so the log could miss some of
// that program's pages, and the queue's later ones wouldn't fit without them.
//
// SQLite counts for each connection what others commit. tx is nil just after a
// commit, and holds the writer's lock before one. A new connection has to begin
// its count under that lock, when the WAL shows whether anyone came between.
func (d *DB) outsider(tx *sql.Tx) error {
	if d.shipping == nil || tx != nil && d.version != 0 {
		return nil
	}
	var now int64
	var err error
	if tx == nil {
		now, err = dataVersion(d.w)
	} else {
		var p Pages
		if p, err = d.tail.next(d.path); err == nil && len(p.No) == 0 {
			d.version, err = dataVersion(tx)
			now = d.version
		}
	}
	if err == nil && (now == 0 || now != d.version) {
		err = errOutsider
	}
	return err
}

// commit ends the transaction of decision next, or of a change without one if
// that is 0, and ships it. The caller holds the writer.
func (d *DB) commit(tx *sql.Tx, next uint64) error {
	var ship func(Pages, error) error
	if d.shipping != nil {
		var err error
		if ship, err = d.shipping.Begin(); err != nil {
			return err // nothing happened
		}
	}
	err := tx.Commit()
	if err != nil && next != 0 {
		err = d.settle(next, err)
	} else if err != nil {
		d.renewWriter()
	}
	if ship == nil {
		return err
	}
	var p Pages
	if !errors.Is(err, errUnsettled) {
		var failed error
		if p, failed = d.tail.next(d.path); failed == nil && len(p.No) == 0 && next != 0 && err == nil {
			failed = errors.New("its pages are not there")
		}
		if failed == nil && err == nil {
			failed = d.outsider(nil)
		}
		if failed != nil {
			err = fmt.Errorf("%w: its pages: %w", errUnsettled, failed)
		}
	}
	if errors.Is(err, errUnsettled) {
		ship(p, err)
		return err
	}
	if failed := ship(p, nil); failed != nil {
		return fmt.Errorf("%w: ship: %w", errUnsettled, failed)
	}
	return err
}
