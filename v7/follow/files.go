//go:build !windows

package follow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
	d   *Donor
	dir string
	ctx context.Context

	mu     sync.Mutex
	dirs   map[string]*body.Listing
	flight map[string]*flight
}

type flight struct {
	done chan struct{}
	err  error
}

func newShelf(ctx context.Context, d *Donor, dir string) *shelf {
	return &shelf{d: d, dir: dir, ctx: ctx, dirs: map[string]*body.Listing{}, flight: map[string]*flight{}}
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
	l = &body.Listing{}
	if err := s.d.patient(s.ctx, routeList, p, l); err != nil {
		return nil, err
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
		if err := s.d.patient(s.ctx, routeFetch, fetchAsk{p, off}, &b); err != nil {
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
	return os.Rename(w.Name(), at)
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
		b, err := d.program(ctx)
		if err != nil {
			return err
		}
		if sum := sha256.Sum256(b); hex.EncodeToString(sum[:]) != a.Program {
			return errors.New("the guest's program does not match its digest")
		}
		old, _ := filepath.Glob(filepath.Join(p.Dir, "*.program"))
		if err := errors.Join(os.WriteFile(at+".new", b, 0o600), os.Rename(at+".new", at)); err != nil {
			return err
		}
		for _, o := range old { // a running guest has its program in memory
			_ = os.Remove(o)
			_ = os.Remove(strings.TrimSuffix(o, ".program") + ".initrd")
		}
	}
	var h hot
	if err := d.call(ctx, routeHot, p.Kind, &h); err != nil {
		return err
	}
	s := newShelf(ctx, d, p.Cache)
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
