// Package carry runs one whole command so that it can be stopped, moved to another
// computer and carried on there, though the command knows nothing about it.
//
// Three parties take part. Home is where the command was typed: it owns the files, the
// output and the final writes. A host is the computer the command runs on now: `myce carry`
// there is an ordinary job, so the queue alone decides who runs the command. The guest is a
// small Linux with one disk. That disk holds everything the command changed, every file of
// home's it has opened and, once frozen, its memory. The disk is the job's save.
package carry

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Env carries home's address to the job. It names where to ask, not what will run.
const Env = "MYCE_CARRY"

// Job is the command of every carried job.
var Job = []string{"myce", "carry"}

// Address is how a host reaches home.
type Address struct {
	Addr, Pin, Token string
}

// Command is what was typed, and as whom.
type Command struct {
	Path, Cwd string
	Argv, Env []string
	Umask     int
	UID, GID  int
	Groups    []int
	Hostname  string
	Same      bool   // stdout and stderr are one stream
	Myce      string // home's own program, which is also the guest's
}

// Boot is what a guest needs to begin.
type Boot struct {
	Command
	Now    int64
	Resume bool
}

// Meta is one directory entry as home has it.
type Meta struct {
	Mode, UID, GID, Nlink uint32
	Size, Mtime, Ctime    int64
	Ino                   uint64
	Link                  string
}

// Sig changes whenever a file does.
func (m *Meta) Sig() string {
	return fmt.Sprintf("%o.%d.%d.%d.%d", m.Mode, m.Size, m.Mtime, m.Ctime, m.Ino)
}

type Listing struct {
	Err   int      // errno
	Names []string // in the folder's own order, which tar and find follow
	Ents  map[string]*Meta
}

type ReadReq struct {
	Path, Sig string
	Off       int64
	N         int
}

type OutReq struct {
	FD   int
	Off  int64
	Data []byte
}

// PutReq sends part of a file the command wrote.
type PutReq struct {
	Run, Path string
	Off       int64
	Data      []byte
}

type Write struct {
	Path     string
	Kind     byte // f file, d folder, o folder replaced, l link, x removed
	Mode     uint32
	UID, GID uint32
	Mtime    int64
	Size     int64
	Link     string
}

// End is a finished command: its writes are already with home, under Run.
type End struct {
	Run    string
	Code   int
	Why    string // not empty: it can't be done faithfully away from home
	Writes []Write
}

// State is what the guest tells its host.
type State struct {
	Kind string // up, frozen, stays, done
	Text string
	Code int
}

func name(parts ...string) string {
	h := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(h[:16])
}

// Tool starts a guest. A worker that has it on its PATH says so, as with any other tool a
// job needs, and the queue sends movable commands only there.
const Tool = "myce-guest"

// Kit is the folder that holds Tool and, beside it, the guest's kernel and files.
func Kit() string {
	if d := os.Getenv("MYCE_GUEST_KIT"); d != "" {
		return d
	}
	at, err := exec.LookPath(Tool)
	if err == nil {
		at, err = filepath.EvalSymlinks(at)
	}
	if err != nil {
		return ""
	}
	return filepath.Dir(at)
}

const chunk = 1 << 20
