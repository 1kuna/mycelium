package one

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"

	"mycelium/v7/body"
)

// tree knows which of home's folders other computers have seen and what
// changed in them since. The kernel reports each change as it happens, so
// asking costs nothing however large the folders are.
type tree struct {
	mu   sync.Mutex
	fd   int
	now  int64
	dirs map[string]*dir
	byWD map[int32]string
}

type dir struct {
	wd      int32            // 0 when it can't be watched: it is read again each time
	whole   int64            // everything may have changed at this moment
	latest  int64            // the newest change
	changed map[string]int64 // name -> when
}

const watched = unix.IN_CREATE | unix.IN_DELETE | unix.IN_MODIFY | unix.IN_ATTRIB | unix.IN_MOVED_FROM | unix.IN_MOVED_TO |
	unix.IN_DELETE_SELF | unix.IN_MOVE_SELF | unix.IN_ONLYDIR

func newTree() *tree {
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		fd = -1
	}
	return &tree{fd: fd, now: 1, dirs: map[string]*dir{}, byWD: map[int32]string{}}
}

// drain takes in every change made before this moment. t.mu is held.
func (t *tree) drain() {
	if t.fd < 0 {
		return
	}
	buf := make([]byte, 64<<10)
	for {
		n, err := unix.Read(t.fd, buf)
		if err == unix.EINTR {
			continue
		}
		if n <= 0 || err != nil {
			return
		}
		t.now++
		for b := buf[:n]; len(b) >= unix.SizeofInotifyEvent; {
			e := (*unix.InotifyEvent)(unsafe.Pointer(&b[0]))
			name := strings.TrimRight(string(b[unix.SizeofInotifyEvent:unix.SizeofInotifyEvent+int(e.Len)]), "\x00")
			b = b[unix.SizeofInotifyEvent+int(e.Len):]
			t.event(e, name)
		}
	}
}

func (t *tree) event(e *unix.InotifyEvent, name string) {
	if e.Mask&unix.IN_Q_OVERFLOW != 0 {
		for _, d := range t.dirs {
			d.whole, d.latest = t.now, t.now
		}
		return
	}
	at, ok := t.byWD[e.Wd]
	if !ok {
		return
	}
	d := t.dirs[at]
	if name != "" {
		d.changed[name], d.latest = t.now, t.now
	}
	if e.Mask&unix.IN_ISDIR != 0 && name != "" && e.Mask&(unix.IN_CREATE|unix.IN_DELETE|unix.IN_MOVED_FROM|unix.IN_MOVED_TO) != 0 {
		t.moved(filepath.Join(at, name)) // another folder may stand here now
	}
	if e.Mask&(unix.IN_DELETE_SELF|unix.IN_MOVE_SELF|unix.IN_IGNORED) != 0 && name == "" {
		t.moved(at)
	}
}

func (t *tree) moved(p string) {
	for q, d := range t.dirs {
		if body.Under(q, p) {
			if d.wd != 0 {
				delete(t.byWD, d.wd)
				_, _ = unix.InotifyRmWatch(t.fd, uint32(d.wd))
				d.wd = 0
			}
			d.whole, d.latest = t.now, t.now
		}
	}
}

// seen is what one computer knows of a folder.
type seen struct {
	seq, at int64
}

// look returns the folder as it is now, or only what changed after s.at when
// that is known, and the moment it stands for. nil means nothing changed.
func (t *tree) look(p string, s *seen, inline func(string, *body.Meta)) (*body.Listing, int64) {
	t.mu.Lock()
	t.drain()
	d := t.dirs[p]
	if d == nil {
		d = &dir{whole: t.now, latest: t.now, changed: map[string]int64{}}
		t.dirs[p] = d
	}
	if d.wd == 0 && t.fd >= 0 {
		// Watch first, read after: a change in between is reported twice
		// rather than never.
		if wd, err := unix.InotifyAddWatch(t.fd, p, watched); err == nil && wd > 0 {
			if o, ok := t.byWD[int32(wd)]; ok && o != p {
				d.wd = 0 // one folder under two names can be watched under one
			} else {
				d.wd, t.byWD[int32(wd)] = int32(wd), p
			}
		}
	}
	at := t.now
	if s != nil && d.wd != 0 && d.whole <= s.at {
		if d.latest <= s.at {
			t.mu.Unlock()
			return nil, at
		}
		var names []string
		for n, when := range d.changed {
			if when > s.at {
				names = append(names, n)
			}
		}
		t.now++ // what happens from here on is later than at
		t.mu.Unlock()
		l := &body.Listing{Since: s.seq, Ents: map[string]*body.Meta{}}
		for _, n := range names {
			if m := body.Lstat(filepath.Join(p, n)); m != nil {
				inline(filepath.Join(p, n), m)
				l.Ents[n] = m
			} else {
				l.Gone = append(l.Gone, n)
			}
		}
		return l, at
	}
	t.now++
	t.mu.Unlock()
	l := &body.Listing{Ents: map[string]*body.Meta{}}
	es, err := os.ReadDir(p)
	if err != nil {
		l.Err = errno(err)
	}
	for _, e := range es {
		q := filepath.Join(p, e.Name())
		if m := body.Lstat(q); m != nil {
			inline(q, m)
			l.Ents[e.Name()] = m
		}
	}
	return l, at
}

func errno(err error) int {
	for {
		switch e := err.(type) {
		case syscall.Errno:
			return int(e)
		case interface{ Unwrap() error }:
			err = e.Unwrap()
		default:
			return int(syscall.EIO)
		}
	}
}
