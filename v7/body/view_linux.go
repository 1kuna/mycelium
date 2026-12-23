package body

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

// View is home's file tree as one process tree sees it: what stood at home
// when it began, with its own changes on top. Everything it was told about
// home is noted, so home can check that it is still true at the end.
type View struct {
	c      *Cache
	fuse   *fuse.Server
	work   string
	upper  string
	mu     sync.Mutex
	dirs   map[string]*Listing
	reads  map[string]string
	opened []string
	why    string
	stop   func()
	bytes  int64
}

// Special is a file in the view's root whose reading ends the trust in the
// view: bind it over a file whose answer would be about the wrong machine.
const Special = ".myce-here"

// Mount puts a view of home at dir/m, with changes collected in upper (nil
// folder names use dir). upper and work must be on one filesystem that
// supports overlay's attributes.
func Mount(dir, upper, work string, c *Cache) (*View, error) {
	v := &View{c: c, dirs: map[string]*Listing{}, reads: map[string]string{}, upper: upper, work: work}
	c.mu.Lock()
	for d, l := range c.dirs {
		v.dirs[d] = l
	}
	c.mu.Unlock()
	for _, d := range []string{dir + "/f", dir + "/m", upper, work} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, err
		}
	}
	long := time.Hour // nothing changes under a process while it runs
	root := &node{v: v, p: "/", m: &Meta{Mode: syscall.S_IFDIR | 0o755, Nlink: 2}}
	srv, err := fs.Mount(dir+"/f", root, &fs.Options{
		EntryTimeout: &long, AttrTimeout: &long, NegativeTimeout: &long,
		MountOptions: fuse.MountOptions{AllowOther: true, DirectMountStrict: true, DisableXAttrs: true, MaxStackDepth: 1,
			FsName: "home", Options: []string{"default_permissions"}, MaxReadAhead: 1 << 20},
	})
	if err != nil {
		return nil, fmt.Errorf("view: %w", err)
	}
	v.fuse = srv
	o := fmt.Sprintf("lowerdir=%s/f,upperdir=%s,workdir=%s,redirect_dir=off,index=off,metacopy=off,xino=on", dir, upper, work)
	if err := unix.Mount("overlay", dir+"/m", "overlay", 0, o); err != nil {
		_ = srv.Unmount()
		return nil, fmt.Errorf("view: overlay: %w", err)
	}
	return v, nil
}

// Dirs is every folder as the view has shown it.
func (v *View) Dirs() map[string]*Listing {
	v.mu.Lock()
	defer v.mu.Unlock()
	return maps.Clone(v.dirs)
}

// Leave takes the view down and keeps what it collected.
func (v *View) Leave(dir string) error {
	if err := unix.Unmount(dir+"/m", 0); err != nil {
		return err
	}
	return v.fuse.Unmount()
}

// Close takes the view down and clears what it kept. If something is still
// mounted, that folder stays: nothing may ever delete its way into home.
func (v *View) Close(dir string) {
	_ = unix.Unmount(dir+"/m", unix.MNT_DETACH)
	_ = v.fuse.Unmount()
	_ = os.RemoveAll(v.upper)
	_ = os.RemoveAll(v.work)
	for _, d := range []string{dir + "/m", dir + "/f", dir} {
		_ = os.Remove(d)
	}
}

// OnDistrust sets what ends the process when its view can no longer be
// trusted. It runs at once if that has already happened.
func (v *View) OnDistrust(stop func()) {
	v.mu.Lock()
	v.stop = stop
	now := v.why != ""
	v.mu.Unlock()
	if now {
		stop()
	}
}

// Distrust records why this process's result can't be used.
func (v *View) Distrust(why string) {
	v.mu.Lock()
	first := v.why == ""
	if first {
		v.why = why
	}
	stop := v.stop
	v.mu.Unlock()
	if first && stop != nil {
		stop()
	}
}

// Seen is what the process learned from home, what it opened, how many
// bytes had to travel for it, and why it can't be trusted ("" when it can).
func (v *View) Seen() (reads []Read, opened []string, moved int64, why string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for p, s := range v.reads {
		reads = append(reads, Read{strings.TrimPrefix(p, "\x00"), s})
	}
	return reads, v.opened, v.bytes, v.why
}

func (v *View) list(d string) *Listing {
	v.mu.Lock()
	l := v.dirs[d]
	v.mu.Unlock()
	if l != nil {
		return l
	}
	l, err := v.c.list(d)
	if err != nil {
		v.Distrust("home: " + err.Error())
		l = &Listing{Err: int(syscall.EIO)}
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if o := v.dirs[d]; o != nil {
		return o // two threads asked; both must be told the same
	}
	v.dirs[d] = l
	return l
}

func (v *View) saw(p, sig string) {
	v.mu.Lock()
	v.reads[p] = sig
	v.mu.Unlock()
}

type node struct {
	fs.Inode
	v *View
	p string
	m *Meta
}

// number is the entry's inode with room above it, where the overlay says which
// layer a file is in: a folder and what is in it are then on one device.
func (m *Meta) number() uint64 {
	if m.Ino>>56 == 0 {
		return m.Ino
	}
	return m.Ino * 0x9e3779b97f4a7c15 >> 8
}

func fill(o *fuse.Attr, m *Meta) {
	o.Mode, o.Uid, o.Gid, o.Nlink, o.Size, o.Ino = m.Mode, m.UID, m.GID, m.Nlink, uint64(m.Size), m.number()
	o.Blocks, o.Blksize = uint64(m.Size+511)/512, 4096
	o.Mtime, o.Mtimensec = uint64(m.Mtime/1e9), uint32(m.Mtime%1e9)
	o.Ctime, o.Ctimensec = uint64(m.Ctime/1e9), uint32(m.Ctime%1e9)
	o.Atime, o.Atimensec = o.Mtime, o.Mtimensec
}

func (n *node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	p := join(n.p, name)
	var m *Meta
	if n.p == "/" && name == Special {
		m = &Meta{Mode: syscall.S_IFREG | 0o444, Nlink: 1}
	} else {
		l := n.v.list(n.p)
		if l.Err != 0 {
			return nil, syscall.Errno(l.Err)
		}
		m = l.Ents[name]
		n.v.saw(p, m.Sig())
		if m == nil {
			return nil, syscall.ENOENT
		}
	}
	if m.Mode&syscall.S_IFMT == syscall.S_IFIFO {
		n.v.Distrust("meets a pipe at home: " + p) // opening it here would wait for nobody
		return nil, syscall.EIO
	}
	fill(&out.Attr, m)
	return n.NewInode(ctx, &node{v: n.v, p: p, m: m}, fs.StableAttr{Mode: m.Mode & syscall.S_IFMT, Ino: m.number()}), 0
}

func (n *node) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	fill(&out.Attr, n.m)
	return 0
}

func (n *node) Readlink(context.Context) ([]byte, syscall.Errno) { return []byte(n.m.Link), 0 }

func (n *node) Readdir(context.Context) (fs.DirStream, syscall.Errno) {
	l := n.v.list(n.p)
	if l.Err != 0 {
		return nil, syscall.Errno(l.Err)
	}
	n.v.saw("\x00"+n.p, l.Names())
	var es []fuse.DirEntry
	for _, k := range slices.Sorted(maps.Keys(l.Ents)) { // the same order every time, for a job that is halfway through
		es = append(es, fuse.DirEntry{Name: k, Mode: l.Ents[k].Mode & syscall.S_IFMT, Ino: l.Ents[k].number()})
	}
	return fs.NewListDirStream(es), 0
}

type opened struct{ f *os.File }

func (o *opened) PassthroughFd() (int, bool) { return int(o.f.Fd()), true }
func (o *opened) Read(_ context.Context, b []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	return fuse.ReadResultFd(o.f.Fd(), off, len(b)), 0
}
func (o *opened) Release(context.Context) syscall.Errno { o.f.Close(); return 0 }

// special gives no answer, because the true one is about home: which
// processor it has, or what is typed there.
type special struct{ v *View }

func (s special) Read(context.Context, []byte, int64) (fuse.ReadResult, syscall.Errno) {
	s.v.Distrust("reads what only home knows: its processor or its keyboard")
	return nil, syscall.EIO
}

func (n *node) Open(context.Context, uint32) (fs.FileHandle, uint32, syscall.Errno) {
	if filepath.Base(n.p) == Special {
		return special{n.v}, fuse.FOPEN_DIRECT_IO, 0
	}
	f, moved, err := n.v.c.open(n.p, n.m)
	n.v.mu.Lock()
	n.v.bytes += moved
	n.v.opened = append(n.v.opened, n.p)
	n.v.mu.Unlock()
	if err != nil {
		n.v.Distrust(err.Error())
		return nil, 0, syscall.EIO
	}
	return &opened{f}, fuse.FOPEN_KEEP_CACHE, 0
}

// Harvest collects what was changed in a view between two moments, by this
// machine's clock.
func Harvest(upper string, began, ended int64) (ws []Write, err error) {
	var total int64
	err = harvest(upper, began, ended, false, func(w Write, p string) error {
		if w.Kind == 'f' {
			st, err := os.Stat(p)
			if err != nil {
				return err
			}
			if total += st.Size(); total > 1<<30 {
				return fmt.Errorf("wrote more than is worth sending")
			}
			if w.Data, err = os.ReadFile(p); err != nil {
				return err
			}
		}
		ws = append(ws, w)
		return nil
	})
	return
}

// HarvestWhole hands on everything a whole command changed, one at a time,
// with where a file's contents are. Nobody can run it again, so what can't
// travel is left out instead of refused.
func HarvestWhole(upper string, began, ended int64, each func(w Write, at string) error) error {
	return harvest(upper, began, ended, true, each)
}

func harvest(upper string, began, ended int64, whole bool, each func(Write, string) error) error {
	names := map[uint64]string{}
	return filepath.WalkDir(upper, func(p string, _ os.DirEntry, e error) error {
		if e != nil || p == upper {
			return e
		}
		var s syscall.Stat_t
		if err := syscall.Lstat(p, &s); err != nil {
			return err
		}
		w := Write{Path: strings.TrimPrefix(p, upper), Mode: s.Mode, Age: ended - s.Mtim.Nano(), Mtime: s.Mtim.Nano()}
		if w.Mtime < began || w.Mtime > ended {
			w.Age = -1
		}
		if s.Mode&syscall.S_IFMT != syscall.S_IFCHR && !whole {
			if err := plain(p, w.Path); err != nil {
				return err
			}
		}
		switch s.Mode & syscall.S_IFMT {
		case syscall.S_IFCHR:
			if s.Rdev != 0 {
				return fmt.Errorf("made a device: %s", w.Path)
			}
			w.Kind = 'x'
		case syscall.S_IFDIR:
			w.Kind = 'd'
			b := make([]byte, 8)
			if n, _ := unix.Lgetxattr(p, "trusted.overlay.opaque", b); n > 0 && b[0] == 'y' {
				w.Kind = 'o'
			}
		case syscall.S_IFLNK:
			w.Kind = 'l'
			w.Link, _ = os.Readlink(p) // a link may lead nowhere
		case syscall.S_IFREG:
			w.Kind = 'f'
			switch first := names[s.Ino]; {
			case s.Nlink == 1:
			case !whole:
				return fmt.Errorf("made two names for one file: %s", w.Path)
			case first != "":
				w.Kind, w.Link = 'h', first
			default:
				names[s.Ino] = w.Path
			}
		case syscall.S_IFSOCK:
			return nil
		default:
			if whole {
				return nil
			}
			return fmt.Errorf("made something that can't be sent: %s", w.Path)
		}
		return each(w, p)
	})
}

// plain refuses extended attributes the process set: home would not get them.
func plain(p, name string) error {
	n, err := unix.Llistxattr(p, nil)
	if err != nil || n == 0 {
		return nil
	}
	b := make([]byte, n)
	n, _ = unix.Llistxattr(p, b)
	for _, a := range strings.Split(string(b[:max(n, 0)]), "\x00") {
		if a != "" && !strings.HasPrefix(a, "trusted.overlay.") {
			return fmt.Errorf("set the attribute %s on %s", a, name)
		}
	}
	return nil
}
