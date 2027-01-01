//go:build linux || darwin

package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

const block = 4096

// lossy is a disk with a power switch. Writes land in the directory behind
// it, and the bytes they replaced are remembered until the file is synced. A
// cut puts back a random part of the unsynced blocks, in no order, as a disk
// that had written some of them would leave them. Names and shrinking count as
// durable at once, which a real disk doesn't promise.
type lossy struct {
	mu    sync.Mutex // held for good after a cut
	files map[uint64]*unsynced
	syncs int
	full  atomic.Bool // no write that needs room succeeds
	slow  string
	rate  int64
}

type unsynced struct {
	f    *os.File
	size int64
	was  map[int64][]byte
}

var disk = lossy{files: map[uint64]*unsynced{}}

func (d *lossy) before(path string, off, n int64) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return
	}
	info, err := f.Stat()
	must(err)
	ino := info.Sys().(*syscall.Stat_t).Ino
	u := d.files[ino]
	if u == nil {
		u = &unsynced{f: f, size: info.Size(), was: map[int64][]byte{}}
		d.files[ino] = u
	} else {
		f.Close()
	}
	for b := off / block; b*block < off+n; b++ {
		if _, saved := u.was[b]; !saved {
			old := make([]byte, block)
			u.f.ReadAt(old, b*block)
			u.was[b] = old
		}
	}
}

func (d *lossy) synced(path string) {
	info, err := os.Stat(path)
	if err != nil {
		return
	}
	ino := info.Sys().(*syscall.Stat_t).Ino
	if u := d.files[ino]; u != nil {
		u.f.Close()
		delete(d.files, ino)
	}
	d.syncs++
}

func (d *lossy) cut() {
	d.mu.Lock()
	keep := []float64{0, 0.5, 0.9}[rand.IntN(3)]
	lost, kept := 0, 0
	for _, u := range d.files {
		grown := int64(0)
		for b, old := range u.was {
			if rand.Float64() < keep {
				kept++
				grown = max(grown, (b+1)*block)
				continue
			}
			lost++
			if rand.IntN(4) == 0 { // torn: some sectors of the block landed
				grown = max(grown, (b+1)*block)
				for at := 0; at < block; at += 512 {
					if rand.IntN(2) == 0 {
						u.f.WriteAt(old[at:at+512], b*block+int64(at))
					}
				}
				continue
			}
			u.f.WriteAt(old, b*block)
		}
		if info, err := u.f.Stat(); err == nil && info.Size() > max(u.size, grown) {
			u.f.Truncate(max(u.size, grown))
		}
	}
	log.Printf("CUT after %d syncs: %d unsynced blocks lost, %d had landed", d.syncs, lost, kept)
	os.Exit(0)
}

type lossyNode struct{ fs.LoopbackNode }

type lossyFile struct {
	*fs.LoopbackFile
	path string
}

// uncached keeps the kernel from caching a file here. Its cache gave back an old
// page right after a write, once in 3 million writes, which no real disk does.
// SQLite shares its index as mapped memory, and that needs the cache.
func uncached(name string) uint32 {
	if strings.HasSuffix(name, "-shm") {
		return 0
	}
	return fuse.FOPEN_DIRECT_IO
}

func (n *lossyNode) at() string { return n.RootData.Path + "/" + n.Path(n.Root()) }

func (n *lossyNode) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	f, fl, err := n.LoopbackNode.Open(ctx, flags)
	if err != 0 {
		return f, fl, err
	}
	return &lossyFile{f.(*fs.LoopbackFile), n.at()}, fl | uncached(n.at()), 0
}

func (n *lossyNode) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	i, f, fl, err := n.LoopbackNode.Create(ctx, name, flags, mode, out)
	if err != 0 {
		return i, f, fl, err
	}
	return i, &lossyFile{f.(*fs.LoopbackFile), n.at() + "/" + name}, fl | uncached(name), 0
}

func (n *lossyNode) Rename(ctx context.Context, name string, to fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	disk.mu.Lock()
	defer disk.mu.Unlock()
	return n.LoopbackNode.Rename(ctx, name, to, newName, flags)
}

func (f *lossyFile) PassthroughFd() (int, bool) { return 0, false }

// where finds the file again if it was renamed while open.
func (f *lossyFile) fd() string {
	n, _ := f.LoopbackFile.PassthroughFd()
	return "/proc/self/fd/" + itoa(n)
}

func itoa(n int) string {
	if n < 10 {
		return string(rune('0' + n))
	}
	return itoa(n/10) + string(rune('0'+n%10))
}

func (f *lossyFile) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	disk.mu.Lock()
	defer disk.mu.Unlock()
	if disk.full.Load() {
		if info, err := os.Stat(f.fd()); err != nil || off+int64(len(data)) > info.Size() {
			return 0, syscall.ENOSPC
		}
	}
	disk.before(f.fd(), off, int64(len(data)))
	return f.LoopbackFile.Write(ctx, data, off)
}

func (f *lossyFile) Allocate(ctx context.Context, off, size uint64, mode uint32) syscall.Errno {
	disk.mu.Lock()
	defer disk.mu.Unlock()
	if disk.full.Load() {
		return syscall.ENOSPC
	}
	disk.before(f.fd(), int64(off), 0)
	return f.LoopbackFile.Allocate(ctx, off, size, mode)
}

func (f *lossyFile) Fsync(ctx context.Context, flags uint32) syscall.Errno {
	disk.mu.Lock()
	defer disk.mu.Unlock()
	if os.Getenv("LAB_BREAK") == "disk" {
		return 0 // a disk that lies
	}
	if strings.Contains(f.path, "/run-") || filepath.Base(f.path) == "competing-write" {
		if _, err := os.Stat(disk.slow); err == nil {
			info, err := os.Stat(f.fd())
			if err != nil {
				return fs.ToErrno(err)
			}
			if u := disk.files[info.Sys().(*syscall.Stat_t).Ino]; u != nil {
				// Other syncs and writes wait behind this flush as they can on
				// a busy disk. Each dirty block is flushed only once.
				time.Sleep(time.Second * time.Duration(len(u.was)*block) / time.Duration(disk.rate))
			}
		}
	}
	disk.synced(f.fd()) // the directory behind is a disk we never cut
	return 0
}

func fuseMain(fl *flag.FlagSet, args []string) error {
	behind, mount := fl.String("behind", "", ""), fl.String("mount", "", "")
	fl.Parse(args)
	disk.slow = filepath.Join(*behind, ".slow-sync")
	disk.rate = 5 << 20
	if speed := os.Getenv("LAB_SLOW_SYNC_MIB"); speed != "" {
		mib, err := strconv.ParseInt(speed, 10, 16)
		if err != nil || mib <= 0 {
			return errors.New("LAB_SLOW_SYNC_MIB must be a positive speed in MiB/s")
		}
		disk.rate = mib << 20
	}
	must(os.MkdirAll(*behind, 0o700))
	must(os.MkdirAll(*mount, 0o700))
	root := &fs.LoopbackRoot{Path: *behind, NewNode: func(r *fs.LoopbackRoot, _ *fs.Inode, _ string, _ *syscall.Stat_t) fs.InodeEmbedder {
		return &lossyNode{fs.LoopbackNode{RootData: r}}
	}}
	n := &lossyNode{fs.LoopbackNode{RootData: root}}
	root.RootNode = n
	second := time.Second
	s, err := fs.Mount(*mount, n, &fs.Options{AttrTimeout: &second, EntryTimeout: &second, MountOptions: fuse.MountOptions{DirectMountStrict: true, FsName: "lossy", MaxWrite: 1 << 20}})
	if err != nil {
		return err
	}
	off := make(chan os.Signal, 1)
	signal.Notify(off, syscall.SIGTERM)
	go func() { <-off; disk.cut() }()
	// USR1 fills the disk, USR2 frees it, HUP stalls it for a while.
	fill := make(chan os.Signal, 1)
	signal.Notify(fill, syscall.SIGUSR1, syscall.SIGUSR2, syscall.SIGHUP)
	go func() {
		for s := range fill {
			if s == syscall.SIGHUP {
				disk.mu.Lock()
				log.Printf("STALLED")
				time.Sleep(15 * time.Second)
				disk.mu.Unlock()
				continue
			}
			disk.full.Store(s == syscall.SIGUSR1)
			log.Printf("FULL %v", s == syscall.SIGUSR1)
		}
	}()
	log.Printf("READY")
	s.Wait()
	return nil
}
