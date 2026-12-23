package carry

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/rpc"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

// Home serves one command to whichever computer runs it.
type Home struct {
	cmd    Command
	dev    uint64
	stage  string
	mu     sync.Mutex
	outs   [3]*os.File
	at     [3]int64
	shown  [3]*os.File // what it has printed, to check a part that is run again
	unlike bool        // a part run again printed something else
	ended  chan End
	closed bool
	close  func()
}

// Open describes argv as typed here and starts serving it. addr is this computer's address
// as the others see it.
func Open(argv []string, addr string) (*Home, Address, error) {
	path, err := exec.LookPath(argv[0])
	if err != nil {
		return nil, Address{}, err
	}
	if path, err = filepath.Abs(path); err != nil {
		return nil, Address{}, err
	}
	c := Command{Path: path, Argv: argv, UID: os.Getuid(), GID: os.Getgid()}
	for _, e := range os.Environ() { // the queue's token is home's, not the command's
		if !strings.HasPrefix(e, contract.EnvToken+"=") {
			c.Env = append(c.Env, e)
		}
	}
	if c.Cwd, err = os.Getwd(); err != nil {
		return nil, Address{}, err
	}
	c.Umask = syscall.Umask(0)
	syscall.Umask(c.Umask)
	c.Groups, _ = os.Getgroups()
	c.Hostname, _ = os.Hostname()
	if c.Myce, err = os.Executable(); err != nil {
		return nil, Address{}, err
	}
	var a, b, root unix.Stat_t
	c.Same = unix.Fstat(1, &a) == nil && unix.Fstat(2, &b) == nil && a.Dev == b.Dev && a.Ino == b.Ino
	if err := unix.Stat("/", &root); err != nil {
		return nil, Address{}, err
	}
	stage, err := os.MkdirTemp(cacheDir(), "carry-")
	if err != nil {
		return nil, Address{}, err
	}
	h := &Home{cmd: c, dev: root.Dev, stage: stage, outs: [3]*os.File{nil, os.Stdout, os.Stderr}, ended: make(chan End, 1)}
	for fd := 1; fd <= 2 && err == nil; fd++ {
		h.shown[fd], err = os.Create(filepath.Join(stage, fmt.Sprint("shown-", fd)))
	}
	if err != nil {
		return nil, Address{}, err
	}
	l, at, err := listen(addr)
	if err != nil {
		os.RemoveAll(stage)
		return nil, Address{}, err
	}
	s := rpc.NewServer()
	if err := s.RegisterName("Home", &homeAPI{h}); err != nil {
		return nil, Address{}, err
	}
	go serve(l, at.Token, s)
	h.close = func() { l.Close(); os.RemoveAll(stage) }
	return h, at, nil
}

func cacheDir() string {
	d, err := os.UserCacheDir()
	if err == nil {
		d = filepath.Join(d, "mycelium")
		err = os.MkdirAll(d, 0o700)
	}
	if err != nil {
		return os.TempDir()
	}
	return d
}

func (h *Home) Close() { h.close() }

// Wait returns once the command has ended and its writes are in place.
func (h *Home) Wait(ctx context.Context) (End, error) {
	select {
	case e := <-h.ended:
		return e, nil
	case <-ctx.Done():
		return End{}, ctx.Err()
	}
}

// JobEnv is the one setting the job carries.
func (a Address) JobEnv() string { b, _ := json.Marshal(a); return string(b) }

type homeAPI struct{ h *Home }

func (a *homeAPI) Command(_ int, c *Command) error { *c = a.h.cmd; return nil }

func (h *Home) meta(p string) (*Meta, error) {
	var s unix.Stat_t
	if err := unix.Lstat(p, &s); err != nil {
		return nil, err
	}
	m := &Meta{Mode: s.Mode, UID: s.Uid, GID: s.Gid, Nlink: uint32(s.Nlink), Size: s.Size, Mtime: s.Mtim.Nano(), Ctime: s.Ctim.Nano(), Ino: s.Ino}
	if s.Dev != h.dev { // two filesystems can use one number for different files
		m.Ino ^= (s.Dev*0x9E3779B97F4A7C15)<<20 | 1<<62
	}
	if s.Mode&unix.S_IFMT == unix.S_IFLNK {
		m.Link, _ = os.Readlink(p)
	}
	return m, nil
}

func (a *homeAPI) List(d string, l *Listing) error {
	l.Ents = map[string]*Meta{}
	var ns []string
	f, err := os.Open(d)
	if err == nil {
		ns, err = f.Readdirnames(-1)
		f.Close()
	}
	if err != nil {
		var no syscall.Errno
		if !errors.As(err, &no) {
			no = syscall.EIO
		}
		l.Err = int(no)
		return nil
	}
	for _, n := range ns {
		if m, err := a.h.meta(filepath.Join(d, n)); err == nil {
			l.Names, l.Ents[n] = append(l.Names, n), m
		}
	}
	return nil
}

func (a *homeAPI) Read(q ReadReq, b *[]byte) error {
	f, err := os.Open(q.Path)
	if err != nil {
		return err
	}
	defer f.Close()
	*b = make([]byte, min(max(q.N, 0), chunk))
	n, err := f.ReadAt(*b, q.Off)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	*b = (*b)[:n]
	if q.Sig != "" {
		if m, err := a.h.meta(q.Path); err != nil || m.Sig() != q.Sig {
			return fmt.Errorf("%s changed at home after the command first looked at it", q.Path)
		}
	}
	return nil
}

// Out shows output once, however often it is sent.
func (a *homeAPI) Out(q OutReq, _ *int) error {
	h := a.h
	h.mu.Lock()
	defer h.mu.Unlock()
	if q.FD != 1 && q.FD != 2 || h.closed {
		return errors.New("no such output")
	}
	skip := h.at[q.FD] - q.Off
	if skip < 0 {
		return errors.New("output is missing before this")
	}
	if skip > 0 { // it carried on from before this was shown
		b := make([]byte, min(skip, int64(len(q.Data))))
		if _, err := h.shown[q.FD].ReadAt(b, q.Off); err != nil {
			return err
		}
		if !bytes.Equal(b, q.Data[:len(b)]) {
			h.unlike = true
		}
	}
	if skip >= int64(len(q.Data)) {
		return nil
	}
	if _, err := h.shown[q.FD].WriteAt(q.Data[skip:], h.at[q.FD]); err != nil {
		return err
	}
	n, err := h.outs[q.FD].Write(q.Data[skip:])
	h.at[q.FD] += int64(n)
	return err
}

func (h *Home) staged(run, p string) string { return filepath.Join(h.stage, name(run, p)) }

func (a *homeAPI) Put(q PutReq, _ *int) error {
	f, err := os.OpenFile(a.h.staged(q.Run, q.Path), os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.WriteAt(q.Data, q.Off)
	return errors.Join(err, f.Close())
}

// Finish takes the first complete ending and applies its writes. Later ones change nothing.
func (a *homeAPI) Finish(e End, _ *int) error {
	h := a.h
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	if e.Why == "" {
		for _, w := range e.Writes { // all of it is here before any of it is used
			if w.Kind == 'f' && w.Size > 0 {
				if s, err := os.Stat(h.staged(e.Run, w.Path)); err != nil || s.Size() != w.Size {
					return fmt.Errorf("home has only part of %s", w.Path)
				}
			}
		}
		for _, w := range e.Writes {
			if err := h.apply(e.Run, w); err != nil {
				e.Why = fmt.Sprintf("home could not write %s: %v", w.Path, err)
				break
			}
		}
	}
	h.closed = true
	h.ended <- e
	return nil
}

func (h *Home) apply(run string, w Write) error {
	p := filepath.Clean("/" + w.Path)
	old, _ := os.Lstat(p)
	perm := os.FileMode(w.Mode & 0o777)
	mode := w.Mode & 0o7777
	switch w.Kind {
	case 'x':
		return os.RemoveAll(p)
	case 'd', 'o':
		if old != nil && (!old.IsDir() || w.Kind == 'o') {
			if err := os.RemoveAll(p); err != nil {
				return err
			}
			old = nil
		}
		if old == nil {
			if err := os.Mkdir(p, perm|0o700); err != nil {
				return err
			}
		} else if old.Sys().(*syscall.Stat_t).Mode&0o7777 == mode {
			return nil
		}
		return unix.Chmod(p, mode)
	case 'l':
		if old != nil {
			if err := os.RemoveAll(p); err != nil {
				return err
			}
		}
		return os.Symlink(w.Link, p)
	}
	if old != nil && old.IsDir() {
		if err := os.RemoveAll(p); err != nil {
			return err
		}
	}
	t, err := os.CreateTemp(filepath.Dir(p), ".myce-*")
	if err != nil {
		return err
	}
	defer os.Remove(t.Name())
	if w.Size > 0 {
		s, err := os.Open(h.staged(run, w.Path))
		if err != nil {
			t.Close()
			return err
		}
		_, err = io.Copy(t, s)
		s.Close()
		if err != nil {
			t.Close()
			return err
		}
	}
	if err := errors.Join(unix.Fchmod(int(t.Fd()), mode), t.Close()); err != nil {
		return err
	}
	at := time.Unix(0, w.Mtime)
	if err := os.Chtimes(t.Name(), at, at); err != nil {
		return err
	}
	return os.Rename(t.Name(), p)
}

// Here runs the command at home after all, exactly as typed.
func (h *Home) Here() error {
	return unix.Exec(h.cmd.Path, h.cmd.Argv, os.Environ())
}

// Digest and Program hand out home's own myce, which the guest runs.
func (a *homeAPI) Digest(_ int, sum *string) error {
	f, err := os.Open("/proc/self/exe")
	if err != nil {
		return err
	}
	defer f.Close()
	d := sha256.New()
	if _, err := io.Copy(d, f); err != nil {
		return err
	}
	*sum = hex.EncodeToString(d.Sum(nil))
	return nil
}

func (a *homeAPI) Program(off int64, b *[]byte) error {
	return a.Read(ReadReq{Path: "/proc/self/exe", Off: off, N: chunk}, b)
}
