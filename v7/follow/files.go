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
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"golang.org/x/sys/unix"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// shelf is the donor's files on this machine's disk, named by what the donor
// said each one was. All of the lane's jobs share it.
//
// Each file has one name, which stays as long as a running job has opened it.
// macOS finds a guest's files again by the name it saw last, whoever used it,
// so a second name that goes away gives another job read errors.
type shelf struct {
	d    *Donor
	dir  string
	uses *os.File // where the running job's process names what it has opened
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
		if known := (*contract.CauseError)(nil); !errors.As(err, &known) {
			err = cause("donor_lost", "the machine its files come from stopped answering: "+err.Error())
		}
		s.lost(err)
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
func (p Plan) listing(i int, dir string) *body.Listing {
	l := body.List(dir, func(string) bool { return true }, p.Folders[i].shows)
	l.Still = true
	for _, m := range l.Ents {
		m.UID, m.GID = uint32(p.About.UID), uint32(p.About.GID)
		m.Ino ^= 1 << 62 // the donor may use the same number
		for _, f := range p.Folders {
			if f.Path != f.Seen && body.Under(m.Link, f.Path) {
				m.Link = f.Seen + strings.TrimPrefix(m.Link, f.Path)
			}
		}
	}
	return l
}

// leads marks folders that are only on the way to the job's.
const leads = 1 << 63

func made(m *body.Meta) bool { return m != nil && m.Ino&leads != 0 }

// lead adds the way to the job's folders, which the donor doesn't have, and to
// the environment it borrowed, which the donor may only have by its name.
func (p Plan) lead(dir string, l *body.Listing) {
	ways := slices.Clone(p.Roots)
	for _, f := range p.Folders {
		ways = append(ways, f.Seen)
	}
	for i, o := range ways {
		if !body.Under(o, dir) || i < len(p.Roots) && o == dir {
			continue
		}
		rest := strings.TrimPrefix(strings.TrimPrefix(o, dir), "/")
		name, _, _ := strings.Cut(rest, "/")
		if l.Fault != "" {
			return
		}
		if l.Err != 0 {
			*l = body.Listing{Still: true}
		}
		if l.Ents == nil {
			l.Ents = map[string]*body.Meta{}
		}
		if l.Ents[name] == nil {
			sum := sha256.Sum256([]byte(filepath.Join(dir, name)))
			m := &body.Meta{Mode: 0o40755, Nlink: 2, Ino: binary.LittleEndian.Uint64(sum[:]) | leads}
			if name == rest && i < len(p.Roots) { // from here on the donor answers
				m.Mode, m.Ino = 0o40700, m.Ino&^leads
			}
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
		l = s.job.listing(i, s.job.here(i, p))
	} else if only {
		l = &body.Listing{Err: 2, Still: true}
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

// again is a folder of the donor's as it is now. A donor that is gone answers
// nothing, and the job goes on: it needs it for something else or not at all.
func (s *shelf) again(p string) (*body.Listing, error) {
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	l := &body.Listing{}
	if err := s.d.call(ctx, routeList, p, l); err != nil {
		return nil, err
	}
	s.job.lead(p, l)
	return l, nil
}

// place makes sure a file is here, and stays while the job runs, and returns
// its name on the shelf.
func (s *shelf) place(p, sig string) (string, error) {
	n := s.name(p, sig)
	s.mu.Lock()
	if f := s.flight[n]; f != nil {
		s.mu.Unlock()
		<-f.done
		return n, f.err
	}
	f := &flight{done: make(chan struct{})} // it stays there: asked again, the answer is the same
	s.flight[n] = f
	s.mu.Unlock()
	f.err = s.take(n, p, sig)
	close(f.done)
	return n, f.err
}

func (s *shelf) take(n, p, sig string) error {
	at := filepath.Join(s.dir, n)
	for range 10 { // room may be made between bringing and keeping it
		there := false
		if err := locked(s.dir, unix.LOCK_SH, func() error {
			if there = whole(at, sig); !there {
				return nil
			}
			if s.uses == nil {
				return nil
			}
			_, err := s.uses.WriteString(n + "\n")
			return err
		}); err != nil {
			return err
		}
		if there {
			_ = os.Chtimes(at, time.Now(), time.Unix(0, 0)) // when it was last wanted
			return nil
		}
		if err := s.fetch(at, p, sig); err != nil {
			return err
		}
	}
	return fmt.Errorf("does not stay on this machine's disk: %s", p)
}

func (s *shelf) fetch(at, p, sig string) error {
	a, n, err := s.keep(at, p, sig, func(off int64) (b body.Blob, err error) {
		return b, s.ask(routeFetch, FetchAsk{p, off}, &b)
	})
	if err == nil {
		err = s.settle([]arrived{a})
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.late.Files++
	s.late.Bytes += n
	return err
}

// whole reports whether at is all of the file that sig was made of.
func whole(at, sig string) bool {
	st, err := os.Lstat(at)
	size, ok := body.SizeIn(sig)
	return err == nil && ok && st.Mode().IsRegular() && st.Size() == size
}

// arrived is a file that is here and has no name on the shelf yet.
type arrived struct {
	w       *os.File
	at, sig string
}

// settle gives files their names, once losing power can no longer leave a
// name without its contents.
func (s *shelf) settle(files []arrived) error {
	if len(files) == 0 {
		return nil
	}
	defer func() {
		for _, a := range files {
			a.w.Close()
			_ = os.Remove(a.w.Name())
		}
	}()
	open := make([]*os.File, len(files))
	for i, a := range files {
		open[i] = a.w
	}
	if err := onDisk(open); err != nil {
		return err
	}
	return locked(s.dir, unix.LOCK_EX, func() error {
		for _, a := range files {
			if whole(a.at, a.sig) { // never replace one: another job's guest may be opening it
				continue
			}
			if err := os.Rename(a.w.Name(), a.at); err != nil {
				return err
			}
		}
		return nil
	})
}

// keep brings a file here, a chunk at a time.
func (s *shelf) keep(at, p, sig string, next func(off int64) (body.Blob, error)) (a arrived, off int64, err error) {
	w, err := os.CreateTemp(s.dir, ".new-*")
	if err != nil {
		return a, 0, err
	}
	defer func() {
		if err != nil {
			w.Close()
			_ = os.Remove(w.Name())
		}
	}()
	for {
		b, err := next(off)
		if err != nil {
			return a, off, err
		}
		if b.Err != "" {
			return a, off, errors.New(b.Err)
		}
		if b.Sig != sig {
			return a, off, fmt.Errorf("changed on the machine it comes from: %s", p)
		}
		if _, err := w.Write(b.Data); err != nil {
			return a, off, err
		}
		off += int64(len(b.Data))
		if len(b.Data) < body.Chunk {
			break
		}
	}
	if size, ok := body.SizeIn(sig); !ok || off != size {
		return a, off, fmt.Errorf("%d bytes came of %s, which has %d", off, p, size)
	}
	return arrived{w, at, sig}, off, w.Chmod(0o444)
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

func (s *shelf) stream(files []wanted) (err error) {
	paths := make([]string, len(files))
	for i, f := range files {
		paths[i] = f.path
	}
	var q bytes.Buffer
	if err := gob.NewEncoder(&q).Encode(paths); err != nil {
		return err
	}
	resp, err := s.d.post(s.ctx, routeMany, q.Bytes())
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
	var here []arrived
	var size int64
	defer func() { err = errors.Join(err, s.settle(here)) }() // what has arrived stays
	for i, f := range files {
		if len(here) == 64 || size > 64<<20 {
			if err := s.settle(here); err != nil {
				return err
			}
			here, size = nil, 0
		}
		var broken error
		a, n, err := s.keep(filepath.Join(s.dir, s.name(f.path, f.sig)), f.path, f.sig, func(int64) (body.Blob, error) {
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
		here, size = append(here, a), size+n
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
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go d.keep(ctx, nil) // it may take longer than a loan lasts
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
	if p.Known == "" { // its guest asks for what it opens, one by one
		return nil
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
	if err := guestProgram(ctx, d, p.Dir, p.About.Program); err != nil {
		return err
	}
	return firstDisk(ctx, d, p.Dir)
}

// guestProgram brings the program that a guest consists of.
func guestProgram(ctx context.Context, d *Donor, dir, sha string) error {
	at := programPath(dir, sha)
	var have file
	if have.read(at); sha != "" && have.sha != sha {
		old, _ := filepath.Glob(filepath.Join(dir, "*.program"))
		if err := d.bring(ctx, routeProgram, sha, at); err != nil {
			return err
		}
		for _, o := range old { // a running guest has its program in memory
			_ = os.Remove(o)
			for _, i := range glob(strings.TrimSuffix(o, ".program") + "*.initrd") {
				_ = os.Remove(i)
			}
		}
	}
	return nil
}

// hot asks what a job is expected to open.
func (d *Donor) hot(ctx context.Context, q hotAsk, h *hot) error {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(q); err != nil {
		return err
	}
	resp, err := d.post(ctx, routeHot, b.Bytes())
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
	maps.DeleteFunc(h.Dirs, func(_ string, l *body.Listing) bool { return l.Broken() != "" }) // the job may ask again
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
		if whole(at, m.Sig()) {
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
		return s.own(p) >= 0 || slices.ContainsFunc(s.job.Folders, func(f folder) bool { return body.Under(f.Seen, p) }) || slices.ContainsFunc(s.job.Roots, func(r string) bool { return body.Under(p, r) })
	}
	u := usedAsk{Kind: s.job.Kind}
	u.Used.Files = slices.DeleteFunc(slices.Clone(opened), foreseen)
	u.Used.Dirs = slices.DeleteFunc(slices.Sorted(maps.Keys(s.asked)), foreseen)
	return u
}

func glob(p string) []string { found, _ := filepath.Glob(p); return found }

const (
	blank    = "scratch.disk"
	diskSize = 1 << 40
)

// firstDisk keeps the empty disk that every guest starts from a copy of.
func firstDisk(ctx context.Context, d *Donor, dir string) error {
	if st, err := os.Lstat(filepath.Join(dir, blank)); err == nil && st.Size() == diskSize {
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
	if err := errors.Join(w.Sync(), w.Close()); err != nil {
		return err
	}
	return os.Rename(w.Name(), filepath.Join(dir, blank))
}

// shelved is the shelf as the machine's cleanup sees it: what was last wanted
// within the same few minutes goes together, oldest first, but what a running job has
// opened stays. Only what is just arriving, or was brought for a job that is
// about to start, has to stay.
type shelved struct{ dir string }

const shelfSpan = 10 * time.Minute

// Shelf lets the machine's cleanup take back what jobs elsewhere left in dir.
func Shelf(dir string) contract.Evictable { return shelved{dir} }

// usesOf is where the processes of running jobs name what they have opened.
func usesOf(cache string) string { return cache + "-uses" }

// locked runs f while no other process here changes what is on the shelf, or
// with LOCK_SH, while none removes anything.
func locked(cache string, how int, f func() error) error {
	if err := os.MkdirAll(usesOf(cache), 0o700); err != nil {
		return err
	}
	l, err := os.OpenFile(filepath.Join(usesOf(cache), "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer l.Close()
	for {
		if err := unix.Flock(int(l.Fd()), how); err == nil {
			return f()
		} else if err != unix.EINTR {
			return err
		}
	}
}

// opens starts the list of what this process's job has opened.
func opens(cache string) (*os.File, error) {
	if err := os.MkdirAll(usesOf(cache), 0o700); err != nil {
		return nil, err
	}
	return os.OpenFile(filepath.Join(usesOf(cache), strconv.Itoa(os.Getpid())), os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o600)
}

// inUse is everything that running jobs have opened. The lists of processes
// that are gone go too.
func inUse(cache string) (map[string]bool, error) {
	out := map[string]bool{}
	es, err := os.ReadDir(usesOf(cache))
	if err != nil && !localfs.Gone(err) {
		return nil, err
	}
	for _, e := range es {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		at := filepath.Join(usesOf(cache), e.Name())
		if errors.Is(unix.Kill(pid, 0), unix.ESRCH) {
			_ = os.Remove(at)
			continue
		}
		b, err := os.ReadFile(at)
		if err != nil && !localfs.Gone(err) {
			return nil, err
		}
		for n := range strings.Lines(string(b)) {
			out[strings.TrimSpace(n)] = true
		}
	}
	return out, nil
}

func (s shelved) each(f func(at string, span int64, m *body.Meta)) error {
	used, err := inUse(s.dir)
	if err != nil {
		return err
	}
	es, err := os.ReadDir(s.dir)
	for _, e := range es {
		if used[e.Name()] {
			continue
		}
		at := filepath.Join(s.dir, e.Name())
		if m := body.Lstat(at); m.Regular() {
			f(at, m.Ctime/int64(shelfSpan), m)
		}
	}
	if localfs.Gone(err) {
		return nil
	}
	return err
}

func fresh(span int64) bool {
	return span >= time.Now().Add(-shelfSpan).UnixNano()/int64(shelfSpan)
}

func shelfKey(span int64) string { return fmt.Sprintf("linux-files-%d", span) }

func (s shelved) Entries() (out []contract.CacheEntry) {
	all := map[int64]uint64{}
	if err := s.each(func(_ string, span int64, m *body.Meta) { all[span] += uint64(m.Size) }); err != nil {
		log.Printf("follow: nothing on the shelf can be cleaned: %v", err)
		return nil
	}
	for span, size := range all {
		out = append(out, contract.CacheEntry{Key: shelfKey(span), Volume: s.dir, Bytes: size, LastUsed: time.Unix(0, span*int64(shelfSpan)), InUse: fresh(span)})
	}
	return out
}

func (s shelved) Remove(ctx context.Context, key string) (err error) {
	err = locked(s.dir, unix.LOCK_EX, func() error { return s.remove(ctx, key) })
	return errors.Join(err, ctx.Err())
}

func (s shelved) remove(ctx context.Context, key string) (err error) {
	looked := s.each(func(at string, span int64, _ *body.Meta) {
		if shelfKey(span) == key && !fresh(span) && ctx.Err() == nil {
			if rerr := os.Remove(at); !errors.Is(rerr, fs.ErrNotExist) {
				err = errors.Join(err, rerr)
			}
		}
	})
	return errors.Join(err, looked)
}
