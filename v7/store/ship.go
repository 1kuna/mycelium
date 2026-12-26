package store

import (
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"time"
)

// Shipping copies each commit's changed pages to the machines that stand by
// (#1176). The database itself then needs no sync: the next start makes another
// from the shipped pages, which a majority has synced.
type Shipping struct {
	// File is the database, made for this run alone. The log's own copy is
	// elsewhere, so nothing another program does to this one outlives the run.
	File string
	// Made is the time of the file's last change, set to one long past before
	// any other program could open it. So whatever changes the file moves it.
	Made time.Time
	// Begin counts a commit before anyone can see it. The writer waits until it
	// has called ship, once, with the pages or with why they can't be told.
	Begin func() (ship func(Pages, error) error, err error)
	// Settle returns a wait for every commit begun so far to reach a majority.
	Settle func() (wait func() error)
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
	seal     *Seal // of the pages, which leave as they are in the WAL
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

// next returns the pages of every commit after the last call. The caller holds
// SQLite's write lock. The checksum chain tells a commit's frames from those an
// earlier WAL left there, and only a commit's last frame says that it was one.
func (w *walTail) next(path string) (p Pages, err error) {
	if w.f == nil {
		if w.f, err = os.Open(path + "-wal"); err != nil {
			return p, err
		}
	}
	var h [32]byte
	if _, err := w.f.ReadAt(h[:], 0); errors.Is(err, io.EOF) && w.offset == 0 {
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
	at := map[uint32]int{} // where a page is in p
	frame := make([]byte, 24+int(w.pageSize))
	plain := frame[24:] // what the checksum is of
	if w.seal != nil {
		plain = make([]byte, w.pageSize)
	}
	offset, s0, s1 := w.offset, w.s0, w.s1
	var nos []uint32 // since the last commit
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
		if w.seal != nil {
			copy(plain, frame[24:])
			w.seal.open(binary.BigEndian.Uint32(frame), plain)
		}
		s0, s1 = w.sum(plain, s0, s1)
		if s0 != binary.BigEndian.Uint32(frame[16:]) || s1 != binary.BigEndian.Uint32(frame[20:]) {
			break
		}
		offset += int64(len(frame))
		nos, data = append(nos, binary.BigEndian.Uint32(frame)), append(data, frame[24:]...)
		size := binary.BigEndian.Uint32(frame[4:])
		if size == 0 {
			continue
		}
		for i, no := range nos {
			page := data[i*int(w.pageSize) : (i+1)*int(w.pageSize)]
			if j, ok := at[no]; ok {
				copy(p.Data[j*int(w.pageSize):], page)
			} else {
				at[no] = len(p.No)
				p.No, p.Data = append(p.No, no), append(p.Data, page...)
			}
		}
		p.Size, nos, data = size, nos[:0], data[:0]
		w.offset, w.s0, w.s1 = offset, s0, s1
	}
	return p, nil
}

// hold begins the transaction of the next decision at once, so that a shipped
// queue has SQLite's write lock between decisions, and while it reads the pages
// to ship. A program that waits for the lock can still get in during a commit,
// before this. SQLite counts what other connections commit, and the run ends
// then: the log must not get pages that build on another program's. The first
// hold has no count to compare, so the file must be as it was made. The caller
// holds wmu.
func (d *DB) hold() error {
	if d.shipping == nil {
		return nil
	}
	tx, err := d.w.Begin()
	if err == nil {
		var now int64
		same := false
		if err = tx.QueryRow("PRAGMA data_version").Scan(&now); err == nil && d.version != 0 {
			same = now == d.version
		} else if err == nil {
			same, err = d.shipping.untouched()
		}
		if err == nil && !same {
			err = errors.New("another program changed the queue's database; the next start drops that change")
		}
		d.version, d.held = now, tx
	}
	if err != nil {
		err = d.check(fmt.Errorf("%w: %w", errUnsettled, err))
	}
	return err
}

// untouched reports whether nobody has written to the file since it was made.
// SQLite's write lock must be held: a commit is then in the WAL or in the file.
func (s *Shipping) untouched() (bool, error) {
	wal, err := os.Stat(s.File + "-wal")
	if err != nil {
		return false, err
	}
	file, err := os.Stat(s.File)
	return err == nil && wal.Size() == 0 && file.ModTime().Equal(s.Made), err
}

// begin starts a decision. The caller holds wmu.
func (d *DB) begin() (*sql.Tx, error) {
	if d.shipping == nil {
		return d.w.Begin()
	}
	tx := d.held
	if d.held = nil; tx == nil {
		return nil, errUnsettled
	}
	return tx, nil
}

// commit ends the transaction of decision next, or of a change without one if
// that is 0, and ships it. The caller holds the writer.
func (d *DB) commit(tx *sql.Tx, next uint64) error {
	if d.shipping == nil {
		err := tx.Commit()
		if err != nil && next != 0 {
			return d.settle(next, err)
		} else if err != nil {
			d.renewWriter()
		}
		return err
	}
	ship, err := d.shipping.Begin()
	if err != nil {
		return err // nothing happened
	}
	var p Pages
	// A commit that fails can still be in the WAL. The log hasn't got it, so the
	// next start is without it.
	if err = tx.Commit(); err == nil {
		err = d.hold()
	}
	if err == nil {
		p, err = d.tail.next(d.path)
	}
	if err == nil && len(p.No) == 0 && next != 0 {
		err = errors.New("its pages are not there")
	}
	if err = ship(p, err); err != nil {
		return fmt.Errorf("%w: ship: %w", errUnsettled, err)
	}
	return nil
}
