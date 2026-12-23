package carry

import (
	"context"
	"encoding/gob"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

// view is home's files as the command first saw them. What it has looked at is kept on the
// guest's disk and travels with it, so those files stay the same after a move and after home
// has gone. A question home can't answer now waits; it is never answered wrongly.
type view struct {
	home *link
	keep string // on the guest's disk
	say  func(string)
	mu   sync.Mutex
	dirs map[string]*Listing
	busy map[string]*sync.Mutex
}

func (v *view) lock(key string) func() {
	v.mu.Lock()
	m := v.busy[key]
	if m == nil {
		m = &sync.Mutex{}
		v.busy[key] = m
	}
	v.mu.Unlock()
	m.Lock()
	return m.Unlock
}

func (v *view) list(d string) *Listing {
	defer v.lock("d" + d)()
	v.mu.Lock()
	l := v.dirs[d]
	v.mu.Unlock()
	if l != nil {
		return l
	}
	l = &Listing{}
	at := filepath.Join(v.keep, "dirs", name(d))
	if f, err := os.Open(at); err == nil {
		err = gob.NewDecoder(f).Decode(l)
		f.Close()
		if err != nil {
			v.say(fmt.Sprintf("the kept listing of %s is damaged: %v", d, err))
			return &Listing{Err: int(syscall.EIO)}
		}
	} else {
		if err := v.home.Call("Host.List", d, l); err != nil {
			v.say(fmt.Sprintf("home could not list %s: %v", d, err))
			return &Listing{Err: int(syscall.EIO)}
		}
		if err := save(at, func(w io.Writer) error { return gob.NewEncoder(w).Encode(l) }); err != nil {
			v.say("the guest's disk: " + err.Error())
			return &Listing{Err: int(syscall.EIO)}
		}
	}
	v.mu.Lock()
	v.dirs[d] = l
	v.mu.Unlock()
	return l
}

func save(at string, fill func(io.Writer) error) error {
	f, err := os.Create(at + ".tmp")
	if err != nil {
		return err
	}
	if err := fill(f); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(at+".tmp", at)
}

// local returns this guest's copy of a file, fetching it the first time.
func (v *view) local(p string, m *Meta) (string, error) {
	sig := m.Sig()
	at := filepath.Join(v.keep, "files", name(p, sig))
	defer v.lock("f" + at)()
	if _, err := os.Stat(at); err == nil {
		return at, nil
	}
	return at, save(at, func(w io.Writer) error {
		for off := int64(0); off < m.Size; {
			var b []byte
			if err := v.home.Call("Host.Read", ReadReq{Path: p, Sig: sig, Off: off, N: chunk}, &b); err != nil {
				return err
			}
			if len(b) == 0 {
				return fmt.Errorf("%s is shorter than home said", p)
			}
			if _, err := w.Write(b); err != nil {
				return err
			}
			off += int64(len(b))
		}
		return nil
	})
}

type node struct {
	fs.Inode
	v *view
	p string
	m *Meta
}

func fill(o *fuse.Attr, m *Meta) {
	o.Ino, o.Mode, o.Uid, o.Gid, o.Nlink, o.Size = m.Ino, m.Mode, m.UID, m.GID, m.Nlink, uint64(m.Size)
	o.Rdev, o.Blocks, o.Blksize = 0, uint64(m.Size+511)/512, 4096
	o.Mtime, o.Mtimensec = uint64(m.Mtime/1e9), uint32(m.Mtime%1e9)
	o.Ctime, o.Ctimensec = uint64(m.Ctime/1e9), uint32(m.Ctime%1e9)
	o.Atime, o.Atimensec = o.Mtime, o.Mtimensec
}

func (n *node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	l := n.v.list(n.p)
	if l.Err != 0 {
		return nil, syscall.Errno(l.Err)
	}
	m := l.Ents[name]
	if m == nil {
		return nil, syscall.ENOENT
	}
	fill(&out.Attr, m)
	return n.NewInode(ctx, &node{v: n.v, p: filepath.Join(n.p, name), m: m}, fs.StableAttr{Mode: m.Mode & syscall.S_IFMT, Ino: m.Ino}), 0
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
	es := make([]fuse.DirEntry, 0, len(l.Names))
	for _, k := range l.Names {
		m := l.Ents[k]
		es = append(es, fuse.DirEntry{Name: k, Mode: m.Mode & syscall.S_IFMT, Ino: m.Ino})
	}
	return fs.NewListDirStream(es), 0
}

type opened struct{ f *os.File }

func (o *opened) PassthroughFd() (int, bool) { return int(o.f.Fd()), true }
func (o *opened) Read(_ context.Context, b []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	return fuse.ReadResultFd(o.f.Fd(), off, len(b)), 0
}
func (o *opened) Release(context.Context) syscall.Errno { o.f.Close(); return 0 }

func (n *node) Open(context.Context, uint32) (fs.FileHandle, uint32, syscall.Errno) {
	at, err := n.v.local(n.p, n.m)
	if err != nil {
		n.v.say(err.Error())
		return nil, 0, syscall.EIO
	}
	f, err := os.Open(at)
	if err != nil {
		n.v.say(err.Error())
		return nil, 0, syscall.EIO
	}
	return &opened{f}, fuse.FOPEN_KEEP_CACHE, 0
}

// mount puts the view at dir.
func (v *view) mount(dir string) (*fuse.Server, error) {
	for _, d := range []string{"dirs", "files"} {
		if err := os.MkdirAll(filepath.Join(v.keep, d), 0o700); err != nil {
			return nil, err
		}
	}
	long := 1000 * time.Hour
	return fs.Mount(dir, &node{v: v, p: "/", m: &Meta{Mode: syscall.S_IFDIR | 0o755, Nlink: 2, Ino: 1}}, &fs.Options{
		EntryTimeout: &long, AttrTimeout: &long, NegativeTimeout: &long,
		MountOptions: fuse.MountOptions{AllowOther: true, DirectMountStrict: true, DisableXAttrs: true, MaxStackDepth: 1,
			FsName: "home", Options: []string{"default_permissions"}, MaxReadAhead: chunk},
	})
}
