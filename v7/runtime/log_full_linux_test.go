package runtime

import (
	"os"
	"syscall"
	"testing"
	"time"
)

// /dev/full fails every output write without consuming disk or jeopardizing
// the exit record. Exercise the actual supervisor, including its pipe drain.
func TestFullSupervisorLogStillRecordsExit(t *testing.T) {
	if _, err := os.Stat("/dev/full"); err != nil {
		t.Skip(err)
	}
	s := spec(t, "printf 'output before exiting\\n'; exit 7")
	if err := os.Symlink("/dev/full", logPath(s.Dirs.Root)); err != nil {
		t.Fatal(err)
	}
	proc := start(t, New(Config{}), s)
	select {
	case exit := <-proc.Done():
		if exit.Code != 7 || exit.Cause != nil {
			t.Fatalf("lost the command exit: %+v", exit)
		}
	case <-time.After(5 * time.Second):
		// Also clean up a supervisor running the old full-disk wait.
		syscall.Kill(proc.Custody().Leader, syscall.SIGKILL)
		t.Fatal("full supervisor log withheld the command exit")
	}
}
