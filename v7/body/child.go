//go:build !windows

package body

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// Child is one process as home was about to start it.
type Child struct {
	Path      string
	Argv, Env []string
	Cwd       string
	Umask     int
	Same      bool                  // stdout and stderr are one stream
	Stdin     string                // the file it reads, "" for nothing
	TTY       map[int]*unix.Winsize // which of its channels are terminals, and their size
	UID, GID  int
	Groups    []int
	Uname     [3]string // home's hostname, release and version
	Root      string    // set by Run

	// Whole is a job's main process, not one child of a command at home:
	// nobody else can run it again, so it gets this guest's own answers and
	// its result counts however it ends.
	Whole bool
	Alone bool      // this guest is a sandbox with one user, which the job sees as itself
	Net   bool      // uses the guest's own network
	Emit  func(Out) `json:"-"` // output as it comes, instead of in Ending
	// Started gets a way to signal the job.
	Started func(func(syscall.Signal)) `json:"-"`
	Hold    []string                   // empty folders of its own over the ones at home
	Bind    [][2]string                // folders of the guest, and where the child finds them
}

// Out is output in the order it was made.
type Out struct {
	FD   uint32
	Data []byte
}

// Ending is how a child ended. Why is not empty when the result can't be
// trusted away from home.
type Ending struct {
	Code         int
	Signal       int // what killed it, for a whole job
	Why          string
	Began, Ended int64
	Out          []Out `json:"-"`
}
