//go:build !windows

package follow

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"golang.org/x/sys/unix"

	"mycelium/v7/body"
	"mycelium/v7/contract"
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
	late   late
	asked  map[string]bool
	dirs   map[string]*body.Listing
	flight map[string]*flight
}

// late is what a job had to wait for because it wasn't foreseen.
type late struct {
	Folders, Files int
	Bytes          int64
}

type flight struct {
	done chan struct{}
	err  error
}

func newShelf(ctx context.Context, d *Donor, p Plan) *shelf {
	return &shelf{d: d, dir: p.Cache, job: p, ctx: ctx, born: time.Now(), dirs: map[string]*body.Listing{}, asked: map[string]bool{}, flight: map[string]*flight{}}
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
		if body.Under(p, f.Path) && (best < 0 || len(f.Path) > len(s.job.Folders[best].Path)) {
			best = i
		}
	}
	return best
}

// here is where a path in folder i really is.
// listing shows a folder of the job's here as the job's user would have it.
func (p Plan) listing(i int, dir string) *body.Listing {
	l := &body.Listing{Ents: map[string]*body.Meta{}}
	es, err := os.ReadDir(dir)
	if err != nil {
		l.Err = 5
		return l
	}
	for _, e := range es {
		if at := filepath.Join(dir, e.Name()); !p.Folders[i].shows(at) {
			continue
		} else if m := body.Lstat(at); m != nil {
			m.UID, m.GID = uint32(p.About.UID), uint32(p.About.GID)
			m.Ino ^= 1 << 62 // the donor may use the same number
			l.Ents[e.Name()] = m
		}
	}
	return l
}

// leads marks folders that are only on the way to the job's.
const leads = 1 << 63

func made(m *body.Meta) bool { return m != nil && m.Ino&leads != 0 }

// lead adds the way to the job's folders, which the donor doesn't have.
func (p Plan) lead(dir string, l *body.Listing) {
	for _, f := range p.Folders {
		o := f.Path
		if !body.Under(o, dir) {
			continue
		}
		rest := strings.TrimPrefix(strings.TrimPrefix(o, dir), "/")
		name, _, _ := strings.Cut(rest, "/")
		if l.Err != 0 {
			*l = body.Listing{}
		}
		if l.Ents == nil {
			l.Ents = map[string]*body.Meta{}
		}
		if l.Ents[name] == nil {
			sum := sha256.Sum256([]byte(filepath.Join(dir, name)))
			m := &body.Meta{Mode: 0o40755, Nlink: 2, Ino: binary.LittleEndian.Uint64(sum[:]) | leads}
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
	s.asked[p] = true
	// The way to the job's folders exists only here.
	above := s.dirs[filepath.Dir(p)]
	only := above != nil && made(above.Ents[filepath.Base(p)])
	s.mu.Unlock()
	if l != nil {
		return l, nil
	}
	if i := s.own(p); i >= 0 {
		l = s.job.listing(i, p)
	} else if only {
		l = &body.Listing{Err: 2}
		s.job.lead(p, l)
	} else {
		l = &body.Listing{}
		if err := s.ask(routeList, p, l); err != nil {
			return nil, err
		}
		s.job.lead(p, l)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.own(p) < 0 && !only {
		s.late.Folders++
	}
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
	n, err := s.keep(at, p, sig, func(off int64) (b body.Blob, err error) {
		return b, s.ask(routeFetch, FetchAsk{p, off}, &b)
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	s.late.Files++
	s.late.Bytes += n
	return err
}

// keep puts a file on the shelf, a chunk at a time.
func (s *shelf) keep(at, p, sig string, next func(off int64) (body.Blob, error)) (off int64, err error) {
	w, err := os.CreateTemp(s.dir, ".new-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(w.Name())
	defer w.Close()
	for {
		b, err := next(off)
		if err != nil {
			return off, err
		}
		if b.Err != "" {
			return off, errors.New(b.Err)
		}
		if b.Sig != sig {
			return off, fmt.Errorf("changed on the machine it comes from: %s", p)
		}
		if _, err := w.Write(b.Data); err != nil {
			return off, err
		}
		off += int64(len(b.Data))
		if len(b.Data) < body.Chunk {
			break
		}
	}
	if err := errors.Join(w.Chmod(0o444), w.Close()); err != nil {
		return off, err
	}
	// Never replace one: another job's guest may be opening it.
	if err := os.Link(w.Name(), at); err != nil && !errors.Is(err, os.ErrExist) {
		return off, err
	}
	return off, nil
}

// wanted is a file that isn't on the shelf yet.
type wanted struct {
	path, sig string
	size      int64
}

// gather brings files in a few streams. One that can't be had is left for
// the job to ask for, if it ever does.
func (s *shelf) gather(files []wanted) error {
	const streams = 4
	slices.SortFunc(files, func(a, b wanted) int { return cmp.Compare(b.size, a.size) })
	var parts [streams][]wanted
	var sizes [streams]int64
	for _, f := range files { // to the stream with the least to do
		i := slices.Index(sizes[:], slices.Min(sizes[:]))
		parts[i], sizes[i] = append(parts[i], f), sizes[i]+f.size+64<<10
	}
	for _, part := range parts {
		slices.Reverse(part) // small ones first: each of those saves as long a wait as a large one
	}
	var errs [streams]error
	var wg sync.WaitGroup
	for i, part := range parts {
		if len(part) != 0 {
			wg.Go(func() { errs[i] = s.stream(part) })
		}
	}
	wg.Wait()
	return errors.Join(errs[:]...)
}

func (s *shelf) stream(files []wanted) error {
	paths := make([]string, len(files))
	for i, f := range files {
		paths[i] = f.path
	}
	var q bytes.Buffer
	if err := gob.NewEncoder(&q).Encode(paths); err != nil {
		return err
	}
	resp, err := s.d.post(s.ctx, routeMany, &q)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	z, err := zstd.NewReader(resp.Body)
	if err != nil {
		return err
	}
	defer z.Close()
	in := gob.NewDecoder(z)
	for i, f := range files {
		var broken error
		_, err := s.keep(filepath.Join(s.dir, s.name(f.path, f.sig)), f.path, f.sig, func(int64) (body.Blob, error) {
			var m many
			if broken = in.Decode(&m); broken == nil && m.I != i {
				broken = errors.New("the files came in another order")
			}
			return m.Blob, broken
		})
		if broken != nil {
			return broken
		}
		var full *fs.PathError
		if errors.As(err, &full) { // this machine's own trouble
			return err
		}
		if err != nil { // the rest of it is still on its way
			return s.gather(files[i+1:])
		}
	}
	return nil
}

func programPath(dir, sha string) string { return filepath.Join(dir, sha+".program") }

// turns lets one job at a time bring the same files. The next finds them here.
var turns struct {
	sync.Mutex
	of map[string]chan struct{}
}

func turn(ctx context.Context, what string) (done func(), err error) {
	turns.Lock()
	if turns.of == nil {
		turns.of = map[string]chan struct{}{}
	}
	c := turns.of[what]
	if c == nil {
		c = make(chan struct{}, 1)
		turns.of[what] = c
	}
	turns.Unlock()
	select {
	case c <- struct{}{}:
		return func() { <-c }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// fetchAll brings the guest's program and everything the job is expected to
// open, so that its own time goes to its work and the donor may leave.
func fetchAll(ctx context.Context, d *Donor, p Plan) error {
	done, err := turn(ctx, p.Dir+"\x00"+strings.Join(p.Roots, "\x00"))
	if err != nil {
		return err
	}
	defer done()
	for try := 1; ; try++ { // what has arrived stays, so trying again goes on from there
		if err = fetch(ctx, d, p); !errors.Is(err, errQuiet) || try == 3 {
			return err
		}
	}
}

func fetch(ctx context.Context, d *Donor, p Plan) error {
	if err := errors.Join(os.MkdirAll(p.Dir, 0o700), os.MkdirAll(p.Cache, 0o700)); err != nil {
		return err
	}
	if err := common(ctx, d, p); err != nil {
		return err
	}
	return foresee(ctx, d, p)
}

// common brings what every guest starts from.
func common(ctx context.Context, d *Donor, p Plan) error {
	done, err := turn(ctx, p.Dir)
	if err != nil {
		return err
	}
	defer done()
	at := programPath(p.Dir, p.About.Program)
	if _, err := os.Stat(at); err != nil {
		old, _ := filepath.Glob(filepath.Join(p.Dir, "*.program"))
		if err := d.bring(ctx, routeProgram, p.About.Program, at); err != nil {
			return err
		}
		for _, o := range old { // a running guest has its program in memory
			_ = os.Remove(o)
			_ = os.Remove(strings.TrimSuffix(o, ".program") + ".initrd")
		}
	}
	return firstDisk(ctx, d, p.Dir)
}

// hot asks what a job is expected to open.
func (d *Donor) hot(ctx context.Context, q hotAsk, h *hot) error {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(q); err != nil {
		return err
	}
	resp, err := d.post(ctx, routeHot, &b)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	z, err := zstd.NewReader(resp.Body)
	if err != nil {
		return err
	}
	defer z.Close()
	return gob.NewDecoder(z).Decode(h)
}

// foresee brings what the job is expected to open. What has gone or changed
// since an earlier job is left for this one to ask about.
func foresee(ctx context.Context, d *Donor, p Plan) error {
	h := hot{}
	if err := d.hot(ctx, hotAsk{p.Kind, p.Roots}, &h); err != nil {
		return err
	}
	s := newShelf(ctx, d, p)
	var missing []wanted
	var size int64
	for _, f := range h.Files {
		l := h.Dirs[filepath.Dir(f)]
		if l == nil || !l.Ents[filepath.Base(f)].Regular() {
			continue
		}
		m := l.Ents[filepath.Base(f)]
		at := filepath.Join(p.Cache, s.name(f, m.Sig()))
		if _, err := os.Stat(at); err == nil {
			_ = os.Chtimes(at, time.Now(), time.Unix(0, 0)) // when it was last wanted
			continue
		}
		missing, size = append(missing, wanted{f, m.Sig(), m.Size}), size+m.Size
	}
	var disk unix.Statfs_t
	if err := unix.Statfs(p.Cache, &disk); err != nil {
		return err
	}
	if room := int64(disk.Bavail) * int64(disk.Bsize) / 2; size > room {
		return cause("disk_full", fmt.Sprintf("its environment needs %d GB of this disk, which can spare %d", size>>30, room>>30))
	}
	if err := s.gather(missing); err != nil {
		return err
	}
	var known bytes.Buffer
	if err := gob.NewEncoder(&known).Encode(h.Dirs); err != nil {
		return err
	}
	return os.WriteFile(p.Known, known.Bytes(), 0o600)
}

// remember starts from the donor's folders as fetchAll found them.
func (s *shelf) remember(known string) error {
	b, err := os.ReadFile(known)
	if err != nil {
		return err
	}
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&s.dirs); err != nil {
		return err
	}
	for p, l := range s.dirs {
		s.job.lead(p, l)
	}
	return nil
}

// missed is what a job opened or looked for that isn't in its environments,
// for the next of its kind.
func (s *shelf) missed(opened []string) usedAsk {
	s.mu.Lock()
	defer s.mu.Unlock()
	foreseen := func(p string) bool {
		return s.own(p) >= 0 || slices.ContainsFunc(s.job.Folders, func(f folder) bool { return body.Under(f.Path, p) }) || slices.ContainsFunc(s.job.Roots, func(r string) bool { return body.Under(p, r) })
	}
	u := usedAsk{Kind: s.job.Kind}
	u.Used.Files = slices.DeleteFunc(slices.Clone(opened), foreseen)
	u.Used.Dirs = slices.DeleteFunc(slices.Sorted(maps.Keys(s.asked)), foreseen)
	return u
}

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

// shelved is the shelf as the machine's cleanup sees it: what was last wanted
// in the same hour goes together, oldest first. Taking files from under a
// running job is safe: what it opens next is brought again.
type shelved struct{ dir string }

// Shelf lets the machine's cleanup take back what jobs elsewhere left in dir.
func Shelf(dir string) contract.Evictable { return shelved{dir} }

func (s shelved) each(f func(at string, hour int64, m *body.Meta)) {
	es, _ := os.ReadDir(s.dir)
	for _, e := range es {
		at := filepath.Join(s.dir, e.Name())
		if m := body.Lstat(at); m.Regular() {
			f(at, m.Ctime/int64(time.Hour), m)
		}
	}
}

func shelfKey(hour int64) string { return fmt.Sprintf("linux-files-%d", hour) }

func (s shelved) Entries() (out []contract.CacheEntry) {
	all := map[int64]uint64{}
	s.each(func(_ string, hour int64, m *body.Meta) { all[hour] += uint64(m.Size) })
	for hour, size := range all {
		out = append(out, contract.CacheEntry{Key: shelfKey(hour), Volume: s.dir, Bytes: size, LastUsed: time.Unix(0, hour*int64(time.Hour))})
	}
	return out
}

func (s shelved) Remove(ctx context.Context, key string) (err error) {
	s.each(func(at string, hour int64, _ *body.Meta) {
		if shelfKey(hour) == key && ctx.Err() == nil {
			if rerr := os.Remove(at); !errors.Is(rerr, fs.ErrNotExist) {
				err = errors.Join(err, rerr)
			}
		}
	})
	return errors.Join(err, ctx.Err())
}
