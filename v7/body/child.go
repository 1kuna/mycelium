//go:build !windows

package body

import "syscall"

// Child is a job's main process.
type Child struct {
	Path      string
	Argv, Env []string
	Cwd       string
	Umask     int
	UID, GID  int
	Groups    []int
	Host      string      // what the system it sees is called
	Net       bool        // uses the guest's own network
	Bind      [][2]string // folders of the guest, and where the child finds them
	Root      string      // set by Run
	Group     string      // the control group it runs in, if any

	Emit    func(Out)                  `json:"-"` // its output as it comes
	Started func(func(syscall.Signal)) `json:"-"` // gets a way to signal the job
}

// Out is output in the order it was made.
type Out struct {
	FD   uint32
	Data []byte
}

// Ending is how a child ended. Why is not empty when that says nothing about
// the job itself.
type Ending struct {
	Code   int
	Signal int // what killed it
	Why    string
	Closed bool // Why is something home has and doesn't show
	Up     bool // not an end: it is running
	Over   bool // it ended by itself or by a signal
}
