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
	Own       []string    // where it may change files; elsewhere that is a reach beyond the guest
	Whole     bool        // the guest is there for this job alone, so its kernel may be asked about it
	Root      string      // set by Run
	Group     string      // the control group it runs in, if any

	// Freezer is where the guest keeps what can freeze a job, "" when it has
	// nothing. Images is where a frozen one goes, and Thaw what it was.
	Freezer, Images string
	Thaw            *Frozen

	Stays   func(why string)           `json:"-"` // it could not be frozen and runs on
	Emit    func(Out)                  `json:"-"` // its output as it comes
	Held    func(Frozen, string)       `json:"-"` // it was copied and stands still until Go, or could not be and runs on
	Started func(func(syscall.Signal)) `json:"-"` // gets a way to signal the job
}

// Frozen is what a guest must know about a job in Images to wake it.
type Frozen struct {
	Root  int       // its main process
	Pipes [2]string // its output and its errors, as it knows them
	Image int       // the last of the copies in Images, which needs those before it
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
	Closed bool    // Why is something home has and doesn't show
	Up     bool    // not an end: it is running
	Over   bool    // it ended by itself or by a signal
	Stays  string  // not an end: it could not be frozen
	Frozen *Frozen // it did not end, but was put away
	Held   *Frozen // not an end: it was copied, and all it said until then is out
	NoCopy string  // not an end: it could not be copied
	Reach  string  // not an end yet: it needs what a guest doesn't have
	// Refused is a port that nobody here listens on. At home somebody may.
	Refused string
}
