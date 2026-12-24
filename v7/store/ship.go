package store

import (
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// StandbyDir is the folder beside a shipped queue's database that holds its
// log. While it is there, the database file alone may lack the last decisions.
const StandbyDir = "standby"

var errShipped = errors.New("store: this queue is copied to other machines, and its last decisions are in the " + StandbyDir + " folder beside it; start the queue instead")

// shippedAlready refuses to open such a database as an ordinary one.
func shippedAlready(path string) error {
	if there, err := exists(filepath.Join(filepath.Dir(path), StandbyDir, "base.json")); err != nil || !there {
		return err
	}
	return errShipped
}

// Shipping copies each commit's changed pages to the machines that stand by
// (#1176). The WAL then needs no sync of its own: a restart throws it away and
// replays the shipped pages, which a majority has synced.
type Shipping struct {
	// Ship takes one commit's pages, in commit order, while the writer waits.
	Ship func(Pages) error
	// Settle returns a wait for everything shipped so far to reach a majority.
	Settle func() (wait func() error)
	// Based says the database file holds everything shipped, synced. The
	// writer waits during the call.
	Based func() error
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

// ship runs after every commit, under the writer lock.
func (d *DB) ship() error {
	if d.shipping == nil {
		return nil
	}
	p, err := d.tail.next(d.path)
	if err != nil {
		return fmt.Errorf("%w: read the WAL: %w", errUnsettled, err)
	}
	if len(p.No) == 0 {
		return nil
	}
	if err := d.shipping.Ship(p); err != nil {
		return fmt.Errorf("%w: ship: %w", errUnsettled, err)
	}
	return nil
}

// checkpointShipped is checkpoint for a shipped database. The file may only
// receive what a majority has: a read transaction stops SQLite's copy at the
// commits that were settled before it.
func (d *DB) checkpointShipped(run func(string) (int, error)) error {
	d.wmu.Lock()
	tx, err := d.r.BeginTx(d.ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		d.wmu.Unlock()
		return err
	}
	var n int
	err = tx.QueryRow("SELECT count(*) FROM meta").Scan(&n)
	settled := d.shipping.Settle()
	d.wmu.Unlock()
	if err == nil {
		err = settled()
	}
	if err == nil {
		_, err = run("PASSIVE")
	}
	if err = errors.Join(err, tx.Rollback()); err != nil {
		return err
	}
	f, err := os.OpenFile(d.path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Sync(); err != nil { // most of the work, before anyone waits for it
		return err
	}
	d.wmu.Lock()
	defer d.wmu.Unlock()
	if err := d.shipping.Settle()(); err != nil {
		return err
	}
	if _, err := run("PASSIVE"); err != nil {
		return err
	}
	if left, err := run("NOOP"); err != nil || left != 0 {
		return err // a reader holds an older state; next time
	}
	if err := f.Sync(); err != nil {
		return err
	}
	return d.shipping.Based()
}
