package body

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

// Store keeps file contents on this machine, named by what home said the
// file was. It outlives a connection, so the next command starts warm.
type Store struct {
	dir   string
	mu    sync.Mutex
	at    map[string]*kept
	n     int
	clock int64
}

type kept struct {
	path string
	size int64
	used int64
}

func NewStore(dir string) (*Store, error) {
	return &Store{dir: dir, at: map[string]*kept{}}, os.MkdirAll(dir, 0o700)
}

// open returns a handle, because the name may be evicted at any moment.
func (s *Store) open(key string) *os.File {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := s.at[key]
	if k == nil {
		return nil
	}
	s.clock++
	k.used = s.clock
	f, err := os.Open(k.path)
	if err != nil {
		delete(s.at, key)
		return nil
	}
	return f
}

func (s *Store) has(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.at[key] != nil
}

// put keeps what write produces under key.
func (s *Store) put(key string, write func(*os.File) error) error {
	s.room()
	s.mu.Lock()
	s.n++
	at := filepath.Join(s.dir, fmt.Sprint(s.n))
	s.mu.Unlock()
	f, err := os.OpenFile(at, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	err = write(f)
	st, serr := f.Stat()
	if err = errors.Join(err, serr, f.Close()); err != nil {
		os.Remove(at)
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.at[key] != nil {
		os.Remove(at)
		return nil
	}
	s.clock++
	s.at[key] = &kept{at, st.Size(), s.clock}
	return nil
}

// room drops what was used longest ago once the disk is three quarters full.
func (s *Store) room() {
	var fs unix.Statfs_t
	if unix.Statfs(s.dir, &fs) != nil || fs.Bavail*4 > fs.Blocks {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := slices.SortedFunc(maps.Keys(s.at), func(a, b string) int { return int(s.at[a].used - s.at[b].used) })
	free := int64(fs.Blocks/2-min(fs.Bavail, fs.Blocks/2)) * int64(fs.Bsize)
	for _, k := range keys {
		if free <= 0 {
			break
		}
		free -= s.at[k].size
		os.Remove(s.at[k].path)
		delete(s.at, k)
	}
}

// Cache is what one connection to home has learned about its files.
type Cache struct {
	home   Home
	name   string // home's identity: another home's file is another file
	store  *Store
	mu     sync.Mutex
	dirs   map[string]*Listing
	flight map[string]*sync.WaitGroup
}

func NewCache(home Home, name string, store *Store) *Cache {
	return &Cache{home: home, name: name, store: store, dirs: map[string]*Listing{}, flight: map[string]*sync.WaitGroup{}}
}

// Learn takes a newer version of a folder, whole or as changes. It reports
// whether the folder is now known at that version.
func (c *Cache) Learn(d string, l *Listing) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	o := c.dirs[d]
	if o != nil && o.Seq >= l.Seq {
		return true
	}
	if l.Since != 0 {
		if o == nil || o.Seq != l.Since {
			return false
		}
		n := &Listing{Seq: l.Seq, Ents: maps.Clone(o.Ents)}
		if n.Ents == nil {
			n.Ents = map[string]*Meta{}
		}
		maps.Copy(n.Ents, l.Ents)
		for _, g := range l.Gone {
			delete(n.Ents, g)
		}
		l = n
	}
	c.dirs[d] = l
	return true
}

// Has reports whether folder d is known at version seq or later.
func (c *Cache) Has(d string, seq int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dirs[d] != nil && c.dirs[d].Seq >= seq
}

// once lets one caller do what several want at the same moment.
func (c *Cache) once(key string, have func() bool, get func()) {
	for {
		c.mu.Lock()
		if have() {
			c.mu.Unlock()
			return
		}
		if w := c.flight[key]; w != nil {
			c.mu.Unlock()
			w.Wait()
			continue
		}
		w := &sync.WaitGroup{}
		w.Add(1)
		c.flight[key] = w
		c.mu.Unlock()
		get()
		c.mu.Lock()
		delete(c.flight, key)
		c.mu.Unlock()
		w.Done()
		return
	}
}

func (c *Cache) list(d string) (l *Listing, err error) {
	c.once("d"+d, func() bool { l = c.dirs[d]; return l != nil }, func() {
		if l, err = c.home.List(d); err == nil {
			c.Learn(d, l)
		}
	})
	return
}

func (c *Cache) key(p, sig string) string { return c.name + "\x00" + p + "\x00" + sig }

// Keep stores contents already in hand.
func (c *Cache) Keep(p, sig string, b []byte) {
	if k := c.key(p, sig); !c.store.has(k) {
		_ = c.store.put(k, func(f *os.File) error { _, err := f.Write(b); return err })
	}
}

func (c *Cache) Kept(p, sig string) bool { return c.store.has(c.key(p, sig)) }

// open returns a local copy of a file's contents and how much had to travel.
func (c *Cache) open(p string, m *Meta) (f *os.File, moved int64, err error) {
	sig := m.Sig()
	if h, ok := c.home.(Placer); ok {
		for range 3 { // room may be made between placing and opening
			at, err := h.Place(p, sig)
			if err != nil {
				return nil, 0, err
			}
			if f, err = os.Open(at); !errors.Is(err, os.ErrNotExist) {
				return f, 0, err
			}
		}
		return nil, 0, fmt.Errorf("does not stay on the machine underneath: %s", p)
	}
	key := c.key(p, sig)
	for range 3 { // a copy can be evicted between being kept and being opened
		c.once("f"+key, func() bool { f = c.store.open(key); return f != nil }, func() {
			err = c.store.put(key, func(w *os.File) error {
				if m.Has || m.Size == 0 {
					_, err := w.Write(m.Data)
					return err
				}
				for moved = 0; moved < m.Size; {
					b, err := c.home.Fetch(p, moved)
					switch {
					case err != nil:
						return err
					case b.Err != "":
						return errors.New(b.Err)
					case b.Sig != sig && b.Sig != Fixed || len(b.Data) == 0:
						return fmt.Errorf("changed at home: %s", p)
					}
					if _, err := w.Write(b.Data); err != nil {
						return err
					}
					moved += int64(len(b.Data))
				}
				return nil
			})
			if err == nil {
				f = c.store.open(key)
			}
		})
		if f != nil || err != nil {
			return
		}
	}
	return nil, moved, syscall.EIO
}

// Warm fetches a file nobody has asked for yet.
func (c *Cache) Warm(p string, m *Meta) {
	if m.Regular() && !c.Kept(p, m.Sig()) {
		if f, _, err := c.open(p, m); err == nil {
			f.Close()
		}
	}
}
