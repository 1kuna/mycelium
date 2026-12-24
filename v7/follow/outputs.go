//go:build !windows

package follow

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"sync"
)

// outputs is what a job writes to its streams. While copies of it are made,
// what it wrote since the last one the queue has waits in a file: if this
// machine is lost, the job writes that again elsewhere, and it is shown once.
type outputs struct {
	mu         sync.Mutex
	held       *os.File // nil when nothing waits
	shown, end int64    // in held
}

func (o *outputs) hold(at string) error {
	f, err := os.OpenFile(at, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.held = f
	return os.Remove(at)
}

func (o *outputs) write(fd int, b []byte) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.held == nil {
		return stream(fd, b)
	}
	rec := append(binary.LittleEndian.AppendUint32([]byte{byte(fd)}, uint32(len(b))), b...)
	n, err := o.held.WriteAt(rec, o.end)
	o.end += int64(n)
	return err
}

func (o *outputs) at() int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.end
}

// show lets out what was written up to at.
func (o *outputs) show(at int64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.showTo(at)
}

func (o *outputs) showTo(at int64) error {
	for o.held != nil && o.shown < at {
		var hd [5]byte
		if _, err := o.held.ReadAt(hd[:], o.shown); err != nil {
			return err
		}
		b := make([]byte, binary.LittleEndian.Uint32(hd[1:]))
		if _, err := o.held.ReadAt(b, o.shown+5); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if err := stream(int(hd[0]), b); err != nil {
			return err
		}
		o.shown += 5 + int64(len(b))
	}
	if o.held != nil && o.shown == o.end { // its room is free again
		o.shown, o.end = 0, 0
		return o.held.Truncate(0)
	}
	return nil
}

// all lets out everything, and holds nothing from then on.
func (o *outputs) all() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.held == nil {
		return nil
	}
	err := errors.Join(o.showTo(o.end), o.held.Close())
	o.held = nil
	return err
}

func stream(fd int, b []byte) error {
	w := os.Stdout
	if fd == 2 {
		w = os.Stderr
	}
	_, err := w.Write(b)
	return err
}
