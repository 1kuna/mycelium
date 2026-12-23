//go:build !windows

package follow

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/body"
)

// shelf is the donor's files on this machine's disk, named by what the donor
// said each one was. All of the lane's jobs share it.
type shelf struct {
	d    *Donor
	dir  string
	ctx  context.Context
	born time.Time
	job  Plan
	lost func(error) // ends the job, which must not see a missing file instead

	mu     sync.Mutex
	dirs   map[string]*body.Listing
	flight map[string]*flight
}

type flight struct {
	done chan struct{}
	err  error
}

func newShelf(ctx context.Context, d *Donor, p Plan) *shelf {
	return &shelf{d: d, dir: p.Cache, job: p, ctx: ctx, born: time.Now(), dirs: map[string]*body.Listing{}, flight: map[string]*flight{}}
}

// ask waits out a donor that is restarting. Once it has waited as long as the
// job has run, starting again elsewhere costs no more than going on waiting.
func (s *shelf) ask(route string, in, out any) error {
	ctx, cancel := context.WithTimeout(s.ctx, max(time.Since(s.born), time.Minute))
	defer cancel()
	err := s.d.patient(ctx, route, in, out)
	if err != nil && s.lost != nil {
		s.lost(cause("donor_lost", "the machine its files come from stopped answering: "+err.Error()))
	}
	return err
}

// own is which of the job's folders p is in, or -1.
func (s *shelf) own(p string) int {
	best := -1
	for i, f := range s.job.Folders {
		if body.Under(p, f.Seen) && (best < 0 || len(f.Seen) > len(s.job.Folders[best].Seen)) {
			best = i
		}
	}
	return best
}

// here is where a path in folder i really is.
func (p Plan) here(i int, seen string) string {
	return p.Folders[i].Path + strings.TrimPrefix(seen, p.Folders[i].Seen)
}

// listing shows a folder of the job's here as the job's user would have it.
func (p Plan) listing(dir string) *body.Listing {
	l := &body.Listing{Seq: 1, Ents: map[string]*body.Meta{}}
	es, err := os.ReadDir(dir)
	if err != nil {
		l.Err = 5
		return l
	}
	for _, e := range es {
		if m := body.Lstat(filepath.Join(dir, e.Name())); m != nil {
			m.UID, m.GID = uint32(p.About.UID), uint32(p.About.GID)
			m.Ino ^= 1 << 62 // the donor may use the same number
			for _, f := range p.Folders {
				if f.Path != f.Seen && body.Under(m.Link, f.Path) {
					m.Link = f.Seen + strings.TrimPrefix(m.Link, f.Path)
				}
			}
			l.Ents[e.Name()] = m
		}
	}
	return l
}

// lead adds the way to the job's folders, which the donor doesn't have.
func (p Plan) lead(dir string, l *body.Listing) {
	for _, f := range p.Folders {
		o := f.Seen
		if !body.Under(o, dir) {
			continue
		}
		rest := strings.TrimPrefix(strings.TrimPrefix(o, dir), "/")
		name, _, _ := strings.Cut(rest, "/")
		if l.Err != 0 {
			*l = body.Listing{Seq: 1}
		}
		if l.Ents == nil {
			l.Ents = map[string]*body.Meta{}
		}
		if l.Ents[name] == nil {
			sum := sha256.Sum256([]byte(filepath.Join(dir, name)))
			m := &body.Meta{Mode: 0o40755, Nlink: 2, Ino: binary.LittleEndian.Uint64(sum[:]) | 1<<63}
			if name == rest {
				m.UID, m.GID = uint32(p.About.UID), uint32(p.About.GID)
			}
			l.Ents[name] = m
		}
	}
}

func (s *shelf) name(p, sig string) string {
	sum := sha256.Sum256([]byte(s.d.Body.Machine + "\x00" + p + "\x00" + sig))
	return hex.EncodeToString(sum[:])
}

func (s *shelf) list(p string) (*body.Listing, error) {
	s.mu.Lock()
	l := s.dirs[p]
	s.mu.Unlock()
	if l != nil {
		return l, nil
	}
	if i := s.own(p); i >= 0 {
		l = s.job.listing(s.job.here(i, p))
	} else {
		l = &body.Listing{}
		if err := s.ask(routeList, p, l); err != nil {
			return nil, err
		}
		s.job.lead(p, l)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if o := s.dirs[p]; o != nil {
		return o, nil
	}
	s.dirs[p] = l
	return l, nil
}

// place makes sure a file is here and returns its name on the shelf.
func (s *shelf) place(p, sig string) (string, error) {
	n := s.name(p, sig)
	at := filepath.Join(s.dir, n)
	s.mu.Lock()
	if f := s.flight[n]; f != nil {
		s.mu.Unlock()
		<-f.done
		return n, f.err
	}
	if _, err := os.Stat(at); err == nil {
		s.mu.Unlock()
		now := time.Now()
		_ = os.Chtimes(at, now, time.Unix(0, 0)) // when it was last wanted
		return n, nil
	}
	f := &flight{done: make(chan struct{})}
	s.flight[n] = f
	s.mu.Unlock()
	f.err = s.fetch(at, p, sig)
	s.mu.Lock()
	delete(s.flight, n)
	s.mu.Unlock()
	close(f.done)
	return n, f.err
}

func (s *shelf) fetch(at, p, sig string) error {
	w, err := os.CreateTemp(s.dir, ".new-*")
	if err != nil {
		return err
	}
	defer os.Remove(w.Name())
	defer w.Close()
	for off := int64(0); ; {
		var b body.Blob
		if err := s.ask(routeFetch, FetchAsk{p, off}, &b); err != nil {
			return err
		}
		if b.Err != "" {
			return errors.New(b.Err)
		}
		if b.Sig != sig {
			return fmt.Errorf("changed on the machine it comes from: %s", p)
		}
		if _, err := w.Write(b.Data); err != nil {
			return err
		}
		off += int64(len(b.Data))
		if len(b.Data) < body.Chunk {
			break
		}
	}
	if err := errors.Join(w.Chmod(0o444), w.Close()); err != nil {
		return err
	}
	// Never replace one: another job's guest may be opening it.
	if err := os.Link(w.Name(), at); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return nil
}

func programPath(dir, sha string) string { return filepath.Join(dir, sha+".program") }

// fetchAll brings the guest's program and everything jobs of this kind
// opened before.
func fetchAll(ctx context.Context, d *Donor, a about, p Plan) error {
	if err := errors.Join(os.MkdirAll(p.Dir, 0o700), os.MkdirAll(p.Cache, 0o700)); err != nil {
		return err
	}
	prune(p.Cache)
	at := programPath(p.Dir, a.Program)
	if _, err := os.Stat(at); err != nil {
		old, _ := filepath.Glob(filepath.Join(p.Dir, "*.program"))
		old = slices.DeleteFunc(old, func(o string) bool { return o == at }) // another job's start may have just put it here
		if err := d.bring(ctx, routeProgram, a.Program, at); err != nil {
			return err
		}
		for _, o := range old { // a running guest has its program in memory
			_ = os.Remove(o)
			for _, i := range glob(strings.TrimSuffix(o, ".program") + "*.initrd") {
				_ = os.Remove(i)
			}
		}
	}
	if err := firstDisk(ctx, d, p.Dir); err != nil {
		return err
	}
	if runtime.GOOS == "linux" { // its guests ask for what they open, one by one
		return nil
	}
	var h hot
	if err := d.call(ctx, routeHot, p.Kind, &h); err != nil {
		return err
	}
	s := newShelf(ctx, d, p)
	gate := make(chan bool, 16)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failed error
	for _, f := range h.Files {
		l := h.Dirs[filepath.Dir(f)]
		if l == nil || !l.Ents[filepath.Base(f)].Regular() {
			continue
		}
		gate <- true
		wg.Go(func() {
			defer func() { <-gate }()
			if _, err := s.place(f, l.Ents[filepath.Base(f)].Sig()); err != nil && ctx.Err() != nil {
				mu.Lock()
				failed = err
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return failed
}

func glob(p string) []string { found, _ := filepath.Glob(p); return found }

const (
	blank    = "scratch.disk"
	diskSize = 1 << 40
)

// firstDisk keeps the empty disk that every guest starts from a copy of.
func firstDisk(ctx context.Context, d *Donor, dir string) error {
	if _, err := os.Stat(filepath.Join(dir, blank)); err == nil {
		return nil
	}
	var es []extent
	if err := d.call(ctx, routeDisk, true, &es); err != nil {
		return err
	}
	w, err := os.CreateTemp(dir, ".new-*")
	if err != nil {
		return err
	}
	defer os.Remove(w.Name())
	defer w.Close()
	if err := w.Truncate(diskSize); err != nil {
		return err
	}
	for _, e := range es {
		if _, err := w.WriteAt(e.Data, e.Off); err != nil {
			return err
		}
	}
	return errors.Join(w.Close(), os.Rename(w.Name(), filepath.Join(dir, blank)))
}

// prune keeps the shelf from filling the disk: it may use up to half of what
// is free without it, and what was wanted longest ago goes first.
func prune(dir string) {
	var fs unix.Statfs_t
	es, err := os.ReadDir(dir)
	if err != nil || unix.Statfs(dir, &fs) != nil {
		return
	}
	var all []*body.Meta
	names := map[*body.Meta]string{}
	var size int64
	for _, e := range es {
		if m := body.Lstat(filepath.Join(dir, e.Name())); m != nil && m.Regular() {
			size += m.Size
			all, names[m] = append(all, m), e.Name()
		}
	}
	most := (int64(fs.Bavail)*int64(fs.Bsize) + size) / 2
	slices.SortFunc(all, func(a, b *body.Meta) int { return int(a.Ctime/1e9 - b.Ctime/1e9) })
	for _, m := range all {
		if size <= most {
			return
		}
		size -= m.Size
		_ = os.Remove(filepath.Join(dir, names[m]))
	}
}
