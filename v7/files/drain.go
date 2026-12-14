package files

import "os"

// drainWindow bounds how much of one sequential write sits dirty or in
// writeback. On ext4 every journal commit waits for that data, so a large
// backlog behind a write-bandwidth cap stalls every fsync on the volume,
// including the queue's database commits.
const drainWindow = mib

// writeback starts writeback of [off, off+n) and waits for the window before
// it. Tests replace it.
var writeback = writebackRange

// drain keeps a sequential writer's dirty backlog to about two windows.
type drain struct {
	f     *os.File
	start int64 // first byte not yet handed to writeback
	pos   int64
}

func newDrain(f *os.File, offset int64) *drain { return &drain{f: f, start: offset, pos: offset} }

func (d *drain) advance(n int) error {
	d.pos += int64(n)
	for d.pos-d.start >= drainWindow {
		if err := writeback(d.f, d.start, drainWindow); err != nil {
			return err
		}
		d.start += drainWindow
	}
	return nil
}

// drainingFile is a file writer that drains as it goes.
type drainingFile struct{ d *drain }

func (w drainingFile) Write(b []byte) (int, error) {
	n, err := w.d.f.Write(b)
	if err == nil {
		err = w.d.advance(n)
	}
	return n, err
}
