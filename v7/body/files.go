// Package body runs one Linux program in a small guest of its own: a virtual
// machine that has nothing of the machine it runs on but what it is given, and
// in it a private view of another machine's files, filled in as they are
// opened. It knows nothing about jobs; package follow builds on it.
package body

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"mycelium/v7/localfs"
)

// Meta is one directory entry as home, the machine whose files are shown, has it.
type Meta struct {
	Mode, UID, GID, Nlink uint32
	Size, Mtime, Ctime    int64
	Ino                   uint64
	Blocks                int64 // of 512 bytes, as du counts them
	Link                  string
	Attrs                 map[string]string // its extended attributes
	Kept                  bool              // home shows that it is there and keeps what is in it
}

// Look describes what is at p on this machine, nil when nothing is. An error
// means that nobody can tell.
func Look(p string) (*Meta, error) {
	m, err := lstat(p)
	if localfs.Gone(err) {
		return nil, nil
	}
	return m, err
}

// Lstat is Look for where it makes no difference why nothing can be said.
func Lstat(p string) *Meta {
	m, err := Look(p)
	if err != nil {
		return nil
	}
	return m
}

const absent = "-"

// Sig changes whenever the entry does. A folder's own times are left out:
// neighbours adding files must not count as a change to the folder.
func (m *Meta) Sig() string {
	if m == nil {
		return absent
	}
	if m.Dir() {
		return fmt.Sprintf("d%o", m.Mode)
	}
	return fmt.Sprintf("%o.%d.%d.%d.%d", m.Mode, m.Size, m.Mtime, m.Ctime, m.Ino)
}

// SizeIn is the size of the file that sig was made of.
func SizeIn(sig string) (n int64, ok bool) {
	var mode uint32
	_, err := fmt.Sscanf(sig, "%o.%d.", &mode, &n)
	return n, err == nil
}

// identity is who a file in a view is, and the number shown for it. Who it is
// comes from its path alone. Home's number can't say: folders are listed at
// different moments, and a number one file gave up in between can be another's
// by then, whose contents would then be shown under both names. The number
// shown keeps the half of home's that git compares, so that it doesn't read
// every file again. Links to one file show one number, as they do at home. It
// leaves the top byte free, where overlay says which layer a file is in.
func identity(p string, m *Meta) (shown, who uint64) {
	sum := func(s string) uint64 { h := sha256.Sum256([]byte(s)); return binary.LittleEndian.Uint64(h[:]) }
	who = sum(p)
	shown = who
	if m.Nlink > 1 && m.Regular() {
		shown = sum(m.Sig())
	}
	return 1<<55 | shown>>9<<32&(1<<55-1) | m.Ino&(1<<32-1), who
}

func (m *Meta) Dir() bool     { return m != nil && m.Mode&syscall.S_IFMT == syscall.S_IFDIR }
func (m *Meta) Regular() bool { return m != nil && m.Mode&syscall.S_IFMT == syscall.S_IFREG }

// Listing is a folder's entries.
type Listing struct {
	Err  int // errno
	Ents map[string]*Meta
	// Closed are names that home has and keeps to itself.
	Closed []string
	// Still is set where nothing is expected to change while a job runs.
	Still bool
	// Asked are the names the job was told about where it isn't, "" for all.
	Asked map[string]bool
	// Fault is why home can't say what is in this folder.
	Fault string
}

// failed notes what kept home from looking. It reports whether there was
// anything.
func (l *Listing) failed(err error) bool {
	if no, ok := localfs.Answer(err); ok {
		l.Err = int(no)
	} else {
		l.Fault = err.Error()
	}
	return err != nil
}

// Broken is why a program can't be told what this listing says, "" when it can.
func (l *Listing) Broken() string {
	if _, ok := localfs.Answer(syscall.Errno(l.Err)); l.Err != 0 && !ok {
		return fmt.Sprintf("error %d", l.Err)
	}
	return l.Fault
}

// List describes a folder on this machine and everything in it that shows
// picks. Closed is what this user may not look at, and what nobody can: a dead
// mount matters only to a job that asks for it, which then runs where it is.
// Neither is expected of what is ours, made by Mycelium or a job, or of the way
// there.
func List(dir string, ours, shows func(p string) bool) *Listing {
	l := &Listing{Ents: map[string]*Meta{}}
	es, err := os.ReadDir(dir)
	broken := func(p string, err error) bool {
		return err != nil && ours(p) && !localfs.Gone(err) && !(errors.Is(err, syscall.EACCES) && localfs.Shut(os.Lstat, dir, os.Getuid()))
	}
	if broken(dir, err) {
		return &Listing{Fault: err.Error()}
	}
	if l.failed(err) {
		return l
	}
	for _, e := range es {
		p := filepath.Join(dir, e.Name())
		if !shows(p) {
			continue
		}
		switch m, err := Look(p); {
		case broken(p, err):
			return &Listing{Fault: err.Error()}
		case err != nil:
			l.Closed = append(l.Closed, e.Name())
		case m != nil:
			l.Ents[e.Name()] = m
		}
	}
	return l
}

// Names is List without a look at each: all of them are closed.
func Names(dir string, shows func(p string) bool) *Listing {
	l := &Listing{Ents: map[string]*Meta{}}
	es, err := os.ReadDir(dir)
	if l.failed(err) {
		return l
	}
	for _, e := range es {
		if shows(filepath.Join(dir, e.Name())) {
			l.Closed = append(l.Closed, e.Name())
		}
	}
	return l
}

// Fixed is the Sig of a file that nobody changes while it is read.
const Fixed = "fixed"

// Blob is part of a file's contents, with what home says the whole file is.
type Blob struct {
	Sig  string
	Data []byte
	Err  string
}

// Home answers questions about home's files. An implementation may wait for
// a lost connection; an error means the answer can't be had, and the program
// that asked is stopped rather than told something untrue.
type Home interface {
	List(dir string) (*Listing, error)
	Place(path, sig string) (string, error) // where in this guest its contents are, once they are there
	Again(dir string) (*Listing, error)     // List as it is now
	InUse(what string) (bool, error)        // InUse at home
}

// Aside reports whether p is in a folder that programs keep only for themselves
// and that changes no result: what Python has compiled, and Go's counts of its
// own use.
func Aside(p string) bool {
	return strings.Contains(p+"/", "/__pycache__/") || strings.Contains(p+"/", "/go/telemetry/")
}

// InUse reports whether something on this machine has what is named: a program
// that listens on "tcp 5432" or "udp 53", a socket "unix @name", "process 1234".
func InUse(what string) (bool, error) {
	kind, name, _ := strings.Cut(what, " ")
	n, err := strconv.Atoi(name)
	switch {
	case kind == "unix":
		return has("/proc/net/unix", func(c []string) bool { return len(c) > 7 && c[7] == name })
	case kind == "process" && err == nil && n != 0:
		return alive(n)
	case kind != "tcp" && kind != "udp" || err != nil:
		return false, fmt.Errorf("nothing to look for: %q", what)
	}
	state, port := map[string]string{"tcp": "0A", "udp": "07"}[kind], fmt.Sprintf(":%04X", n)
	for _, f := range []string{"/proc/net/" + kind, "/proc/net/" + kind + "6"} {
		if there, err := has(f, func(c []string) bool { return len(c) > 3 && c[3] == state && strings.HasSuffix(c[1], port) }); there || err != nil {
			return there, err
		}
	}
	return false, nil
}

func has(file string, line func([]string) bool) (bool, error) {
	b, err := os.ReadFile(file)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	for l := range strings.Lines(string(b)) {
		if line(strings.Fields(l)) {
			return true, nil
		}
	}
	return false, err
}

// Chunk is the most of a file that travels in one Blob.
const Chunk = 4 << 20

// Under reports whether p is d or inside it.
func Under(p, d string) bool {
	return p == d || strings.HasPrefix(p, strings.TrimSuffix(d, "/")+"/")
}
