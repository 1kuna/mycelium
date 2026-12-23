// Package body is an attached computer's side of one computer made of many:
// a small Linux guest, and in it a private view of another machine's files,
// filled in as they are opened. It knows nothing about how work is spread
// (package one) or moved; both build on it.
//
// The machine lending itself (Serve) holds the token and the certificate and
// passes bytes to the guest. The guest has nothing of the machine it runs on
// but what it is given: folders, a scratch disk or a network for one job (Own),
// none of them for work that is spread. Its one program is home's own myce, so
// both ends of a connection are always the same version.
package body

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
)

// UsesGPU is why a program that looked for a GPU has to run at home.
const UsesGPU = "looks for a GPU, and it may use the one where it was typed"

// Meta is one directory entry as home has it.
type Meta struct {
	Mode, UID, GID, Nlink uint32
	Size, Mtime, Ctime    int64
	Ino                   uint64
	Link                  string
	Data                  []byte // small project and system files ride along
	Has                   bool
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

// Contents is the part of a file's Sig that a new name for it leaves alone.
func Contents(sig string) string {
	f := strings.Split(sig, ".")
	if len(f) == 5 {
		f[3] = "" // when it last changed in any way
	}
	return strings.Join(f, ".")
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

// Listing is a folder's entries, or with Since set only what changed after
// that version of it. An entry that is gone is nil in Gone, not in Ents.
type Listing struct {
	Seq, Since int64
	Err        int // errno
	Ents       map[string]*Meta
	Gone       []string
}

// Names is the folder's identity as someone who lists it sees it.
func (l *Listing) Names() string {
	n := make([]string, 0, len(l.Ents))
	for k := range l.Ents {
		n = append(n, k)
	}
	return NamesSig(n)
}

func NamesSig(n []string) string {
	sort.Strings(n)
	return "n" + strings.Join(n, "\x00")
}

// Read is one fact about home that a process was told.
type Read struct{ Path, Sig string }

// Write is one change a process made, to be made at home when it has ended.
type Write struct {
	Path string
	Kind byte // f file, d folder, o folder replaced, l link, h another name for Link, x removed
	Mode uint32
	// A file written while the process ran is dated by its age when the
	// process ended, so clocks that differ can't make it look stale to make.
	// One given another date on purpose keeps exactly that date.
	Age   int64
	Mtime int64 // used when Age < 0
	Data  []byte
	Kept  string `json:"-"` // the file its contents are in, instead of Data
	Link  string
	New   bool // it took the place of what had this name, rather than being written into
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
// a lost connection; an error means the answer can't be had, and the process
// that asked is stopped rather than told something untrue.
type Home interface {
	List(dir string) (*Listing, error)
	Fetch(path string, off int64) (Blob, error) // at most Chunk bytes
}

// Placer is a Home whose file contents are already in a folder of this
// guest: Place says where, once they are there.
type Placer interface {
	Place(path, sig string) (string, error)
}

const Chunk = 4 << 20

// Under reports whether p is d or inside it.
func Under(p, d string) bool {
	return p == d || strings.HasPrefix(p, strings.TrimSuffix(d, "/")+"/")
}

func join(d, n string) string { return filepath.Join(d, n) }
