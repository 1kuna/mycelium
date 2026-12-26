//go:build !windows

package follow

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"mycelium/v7/contract"
)

// outputs is what a job writes to its streams. While copies of it are made,
// what it wrote since the last one the queue has waits in a file: if this
// machine is lost, the job writes that again elsewhere, and it is shown once.
// What is let out stays there until the queue has that too, and goes with each
// copy, as the job doesn't write it again after that.
type outputs struct {
	mu   sync.Mutex
	held *os.File // nil while no copies are made
	log  string   // says how much of the output the queue has
	own  string   // contract.LogApartFile
	tail string   // contract.LogTailFile

	kept, shown, end int64 // in held: before kept the queue has it, before shown it is let out
	keptAt, sent     int64 // the same two, in all this attempt's output
}

func (o *outputs) hold(at string) error {
	f, err := os.OpenFile(at, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.held, o.keptAt = f, o.sent
	o.kept, o.shown, o.end = 0, 0, 0
	return os.Remove(at)
}

func (o *outputs) write(fd int, b []byte) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.held == nil {
		return o.stream(fd, b)
	}
	rec := append(binary.LittleEndian.AppendUint32([]byte{byte(fd)}, uint32(len(b))), b...)
	n, err := o.held.WriteAt(rec, o.end)
	o.end += int64(n)
	return err
}

// noted marks the stream of what is Mycelium's own, beside 1 and 2.
const noted = 4

// anew says that from here on the job prints what its save has too.
func (o *outputs) anew() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.apart(-1)
}

// apart says that the next n bytes let out are nothing a job that goes on from
// its save would print.
func (o *outputs) apart(n int64) error {
	if o.own == "" {
		return nil
	}
	return contract.AppendApart(o.own, o.sent, n)
}

func (o *outputs) at() int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.end
}

// record is the stream and length of the one at off.
func (o *outputs) record(off int64) (fd int, n int64, err error) {
	var hd [5]byte
	if _, err = o.held.ReadAt(hd[:], off); err != nil {
		return 0, 0, err
	}
	return int(hd[0]), int64(binary.LittleEndian.Uint32(hd[1:])), nil
}

// show lets out what was written up to at.
func (o *outputs) show(at int64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.showTo(at)
}

func (o *outputs) showTo(at int64) error {
	for o.held != nil && o.shown < at {
		fd, n, err := o.record(o.shown)
		if err != nil {
			return err
		}
		b := make([]byte, n)
		if _, err := o.held.ReadAt(b, o.shown+5); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if err := o.stream(fd, b); err != nil {
			return err
		}
		o.shown += 5 + n
	}
	return nil
}

// tidy drops what the queue has by now.
func (o *outputs) tidy() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.held == nil {
		return nil
	}
	b, err := os.ReadFile(o.log)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	has, perr := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err := errors.Join(err, perr); err != nil {
		return err
	}
	for o.kept < o.shown {
		_, n, err := o.record(o.kept)
		if err != nil {
			return err
		}
		if o.keptAt+n > has {
			return nil
		}
		o.kept, o.keptAt = o.kept+5+n, o.keptAt+n
	}
	if o.kept == o.end && o.end > 0 { // its room is free again
		o.kept, o.shown, o.end = 0, 0, 0
		return o.held.Truncate(0)
	}
	return nil
}

// over lets out everything once the job has ended. No copy will hold the rest,
// so it is marked as what the job prints again if this machine is lost now.
func (o *outputs) over() error {
	o.mu.Lock()
	rest := o.held != nil && o.shown < o.end && o.tail != ""
	sent := o.sent
	o.mu.Unlock()
	if rest {
		if err := os.WriteFile(o.tail, strconv.AppendInt(nil, sent, 10), 0o600); err != nil {
			return errors.Join(err, o.all())
		}
	}
	return o.all()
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

func (o *outputs) stream(fd int, b []byte) error {
	w := os.Stdout
	if fd != 1 {
		w = os.Stderr
	}
	if fd == noted {
		if err := o.apart(int64(len(b))); err != nil {
			return err
		}
	}
	n, err := w.Write(b)
	o.sent += int64(n)
	return err
}

// upTo gives what the queue lacks up to at, and where that begins in all the
// output, for a save. It is nil when there is nothing.
func (o *outputs) upTo(at int64) func(io.Writer) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	from, held, sent := o.kept, o.held, o.keptAt
	if held == nil || from >= at {
		return nil
	}
	return func(w io.Writer) error {
		if err := binary.Write(w, binary.LittleEndian, sent); err != nil {
			return err
		}
		in := bufio.NewReaderSize(io.NewSectionReader(held, from, at-from), 1<<16)
		for {
			var hd [5]byte
			if _, err := io.ReadFull(in, hd[:]); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			if _, err := io.CopyN(w, in, int64(binary.LittleEndian.Uint32(hd[1:]))); err != nil {
				return err
			}
		}
	}
}

// catchUp lets out what the job had printed by its save in dir and the queue
// never got. What the job prints itself comes after.
func (o *outputs) catchUp(dir string) error {
	s, err := savedFiles(dir)
	if err != nil {
		return err
	}
	f, err := os.Open(filepath.Join(dir, contract.ProgramOutput(s.Generation)))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	var from int64
	if err := binary.Read(f, binary.LittleEndian, &from); err != nil {
		return err
	}
	if _, err := f.Seek(max(0, s.Shown-from), io.SeekCurrent); err != nil {
		return err
	}
	b := make([]byte, 1<<16)
	for {
		n, err := f.Read(b)
		if n > 0 {
			if err := o.write(1, b[:n]); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return o.show(o.at())
		} else if err != nil {
			return err
		}
	}
}
