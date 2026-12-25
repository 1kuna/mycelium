package body

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

// View is home's file tree as one job sees it: what stood at home when the
// job first looked, with its own changes on top.
type View struct {
	home   Home
	fuse   *fuse.Server
	mu     sync.Mutex
	dirs   map[string]*Listing
	opened map[string]bool
	own    []string // the job's own folders
	why    string
	closed bool // why is something home keeps to itself
	stop   func()
}

// Mount puts a view of home at dir/m, with changes collected in dir/u. dir must
// be on a filesystem that supports overlay's attributes. known is what the job
// has been told in an earlier guest: whatever changed since, it goes on seeing that.
func Mount(dir string, home Home, known map[string]*Listing) (*View, error) {
	v := &View{home: home, dirs: maps.Clone(known)}
	if v.dirs == nil {
		v.dirs = map[string]*Listing{}
	}
	for _, d := range []string{"/f", "/m", "/u", "/w"} {
		if err := os.MkdirAll(dir+d, 0o755); err != nil {
			return nil, err
		}
	}
	long := time.Hour // nothing changes under a job while it runs
	root := &node{v: v, p: "/", m: &Meta{Mode: syscall.S_IFDIR | 0o755, Nlink: 2}}
	srv, err := fs.Mount(dir+"/f", root, &fs.Options{
		EntryTimeout: &long, AttrTimeout: &long, NegativeTimeout: &long,
		MountOptions: fuse.MountOptions{AllowOther: true, DirectMountStrict: true,
			FsName: "home", Options: []string{"default_permissions"}, MaxReadAhead: 1 << 20, MaxWrite: 1 << 20, DisableSplice: true},
	})
	if err != nil {
		return nil, fmt.Errorf("view: %w", err)
	}
	v.fuse = srv
	o := fmt.Sprintf("lowerdir=%s/f,upperdir=%s/u,workdir=%s/w,redirect_dir=off,metacopy=off,index=off,xino=on", dir, dir, dir)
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
	all := maps.Clone(v.dirs)
	for d, l := range all {
		if l.Asked != nil {
			c := *l
			c.Asked = maps.Clone(l.Asked)
			all[d] = &c
		}
	}
	return all
}

// Leave takes the view down once nothing uses it, and keeps what it collected.
func (v *View) Leave(dir string) error {
	if err := unix.Unmount(dir+"/m", 0); err != nil {
		return err
	}
	return v.fuse.Unmount()
}

// Close takes the view down.
func (v *View) Close(dir string) error {
	return errors.Join(unix.Unmount(dir+"/m", unix.MNT_DETACH), v.fuse.Unmount())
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

// meets ends a job that looks for something home has and doesn't show. Going
// on as if it weren't there could change the result.
func (v *View) meets(p string) {
	v.Reach("it looks for " + p + ", which stays on the machine that has it")
}

// Met reports whether that is something home keeps to itself.
func (v *View) Met() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.closed
}

// Seen is what the job opened, and why its view can't be trusted ("" when it can).
func (v *View) Seen() (opened []string, why string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return slices.Sorted(maps.Keys(v.opened)), v.why
}

func (v *View) list(d string) *Listing {
	v.mu.Lock()
	l := v.dirs[d]
	v.mu.Unlock()
	if l != nil {
		return l
	}
	l, err := v.home.List(d)
	why := ""
	if err != nil {
		why = err.Error()
	} else {
		why = l.Broken()
	}
	if why != "" {
		v.Distrust("home: listing " + d + ": " + why)
		l = &Listing{Err: int(syscall.EIO)}
	}
	apart(d, l)
	v.mu.Lock()
	defer v.mu.Unlock()
	if o := v.dirs[d]; o != nil {
		return o // two threads asked; both must be told the same
	}
	v.dirs[d] = l
	return l
}

// apart leaves out of home's /dev what a guest has there by itself.
func apart(d string, l *Listing) {
	if d == "/dev" {
		own := func(n string) bool { return slices.Contains(ownDevices, n) }
		l.Closed = slices.DeleteFunc(l.Closed, own)
		maps.DeleteFunc(l.Ents, func(n string, _ *Meta) bool { return own(n) })
	}
}

type node struct {
	fs.Inode
	v  *View
	p  string
	m  *Meta
	id uint64
}

func fill(o *fuse.Attr, m *Meta, id uint64) {
	o.Mode, o.Uid, o.Gid, o.Nlink, o.Size, o.Ino = m.Mode, m.UID, m.GID, m.Nlink, uint64(m.Size), id
	o.Blocks, o.Blksize = uint64(m.Blocks), 4096
	o.Mtime, o.Mtimensec = uint64(m.Mtime/1e9), uint32(m.Mtime%1e9)
	o.Ctime, o.Ctimensec = uint64(m.Ctime/1e9), uint32(m.Ctime%1e9)
	o.Atime, o.Atimensec = o.Mtime, o.Mtimensec
}

func (n *node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	p := filepath.Join(n.p, name)
	l := n.v.list(n.p)
	if l.Err != 0 {
		return nil, syscall.Errno(l.Err)
	}
	n.v.asks(l, name)
	m := l.Ents[name]
	if m == nil {
		if slices.Contains(l.Closed, name) {
			n.v.meets(p)
			return nil, syscall.EIO
		}
		return nil, syscall.ENOENT
	}
	switch m.Mode & syscall.S_IFMT {
	case syscall.S_IFREG, syscall.S_IFDIR, syscall.S_IFLNK:
	default: // nobody here is at the other end of a pipe or socket, and a device is the machine's
		n.v.meets(p)
		return nil, syscall.EIO
	}
	id, who := identity(p, m)
	fill(&out.Attr, m, id)
	return n.NewInode(ctx, &node{v: n.v, p: p, m: m, id: id}, fs.StableAttr{Mode: m.Mode & syscall.S_IFMT, Ino: id, Gen: who}), 0
}

func (n *node) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	fill(&out.Attr, n.m, n.id)
	return 0
}

func (n *node) Readlink(context.Context) ([]byte, syscall.Errno) { return []byte(n.m.Link), 0 }

func (n *node) Listxattr(_ context.Context, to []byte) (uint32, syscall.Errno) {
	var all []byte
	for _, k := range slices.Sorted(maps.Keys(n.m.Attrs)) {
		all = append(append(all, k...), 0)
	}
	return give(to, all)
}

func (n *node) Getxattr(_ context.Context, name string, to []byte) (uint32, syscall.Errno) {
	val, ok := n.m.Attrs[name]
	if !ok {
		return 0, syscall.ENODATA
	}
	return give(to, []byte(val))
}

func give(to, b []byte) (uint32, syscall.Errno) {
	if len(b) > len(to) { // asked for its size, or with too little room
		return uint32(len(b)), syscall.ERANGE
	}
	return uint32(copy(to, b)), 0
}

func (n *node) Readdir(context.Context) (fs.DirStream, syscall.Errno) {
	l := n.v.list(n.p)
	if l.Err != 0 {
		return nil, syscall.Errno(l.Err)
	}
	if len(l.Ents) == 0 && len(l.Closed) != 0 {
		n.v.meets(n.p)
		return nil, syscall.EIO
	}
	n.v.asks(l, "")
	var es []fuse.DirEntry
	for _, k := range slices.Sorted(maps.Keys(l.Ents)) {
		id, _ := identity(filepath.Join(n.p, k), l.Ents[k])
		es = append(es, fuse.DirEntry{Name: k, Mode: l.Ents[k].Mode & syscall.S_IFMT, Ino: id})
	}
	return fs.NewListDirStream(es), 0
}

// opened is a file as its reader has it. Every read comes through here the
// first time, so that none fails or falls short without the job ending: some
// programs would take that for an answer.
type opened struct {
	n *node
	f *os.File
}

func (o *opened) Read(_ context.Context, b []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	b = b[:min(int64(len(b)), max(o.n.m.Size-off, 0))]
	if n, err := o.f.ReadAt(b, off); n < len(b) {
		o.n.v.Distrust(fmt.Sprintf("reading %s at %d: %v", o.n.p, off+int64(n), err))
		return nil, syscall.EIO
	}
	return fuse.ReadResultData(b), 0
}

func (o *opened) Release(context.Context) syscall.Errno { o.f.Close(); return 0 }

func (n *node) Open(context.Context, uint32) (fs.FileHandle, uint32, syscall.Errno) {
	if n.m.Kept {
		n.v.meets(n.p)
		return nil, 0, syscall.EIO
	}
	f, err := n.v.open(n.p, n.m.Sig())
	if err != nil {
		n.v.Distrust(err.Error())
		return nil, 0, syscall.EIO
	}
	// Nothing here is written, so a close has nothing to say. It mustn't ask either:
	// a program that this process starts closes its copies while this one stands still.
	return &opened{n, f}, fuse.FOPEN_KEEP_CACHE | fuse.FOPEN_NOFLUSH, 0
}

func (v *View) open(p, sig string) (*os.File, error) {
	v.mu.Lock()
	if v.opened == nil {
		v.opened = map[string]bool{}
	}
	v.opened[p] = true
	v.mu.Unlock()
	at, err := v.home.Place(p, sig)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(at) // what is placed stays while the job runs
	if err != nil {
		return nil, err
	}
	// The view keeps what was read of it, so the guest need not keep what it
	// got from the machine underneath as well.
	var on unix.Statfs_t
	if unix.Fstatfs(int(f.Fd()), &on) == nil && on.Type == unix.FUSE_SUPER_MAGIC {
		_, _ = unix.FcntlInt(f.Fd(), unix.F_SETFL, unix.O_RDONLY|unix.O_DIRECT)
	}
	return f, nil
}
