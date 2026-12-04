package myce

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"syscall"
)

type executionOwnerWatch struct {
	pipe *os.File
	cmd  *exec.Cmd
}

// Keep the shell available for the watcher if a stopped group is orphaned.
// The payload retains its own HUP disposition.
const supervisorChild = `trap '' HUP; (trap - HUP; exec "$@")`

// Start before opening the payload gate. This sibling owns a separate session
// and stays runnable even when the entire attempt is stopped. The execution
// owner alone holds the lifetime pipe's write end.
func startExecutionOwnerWatch(group int, birth string, anchorGate *os.File) (*executionOwnerWatch, error) {
	executable, err := os.Executable()
	if err != nil {
		return nil, err
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	cmd := exec.Command(executable, "_watch-execution-owner", strconv.Itoa(group), birth)
	cmd.Env = []string{"PATH=/usr/bin:/bin", "GORACE=atexit_sleep_ms=0"}
	cmd.Stdin = reader
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if anchorGate != nil {
		// Keep the native anchor alive until the watcher can verify its birth
		// and signal the group, even after the owner's gate writer closes.
		cmd.ExtraFiles = []*os.File{anchorGate}
	}
	if err := cmd.Start(); err != nil {
		writer.Close()
		return nil, err
	}
	return &executionOwnerWatch{pipe: writer, cmd: cmd}, nil
}

func (w *executionOwnerWatch) close() {
	if w == nil || w.pipe == nil {
		return
	}
	// A byte retires the watcher during ordinary cleanup. A bare EOF means
	// the execution owner died and nobody remains to release the group.
	_, _ = w.pipe.WriteString("D")
	_ = w.pipe.Close()
	_ = w.cmd.Wait()
	w.pipe = nil
}

// WatchExecutionOwner is the private subprocess entry point.
func WatchExecutionOwner(pipe io.Reader, args []string) error {
	if len(args) != 2 {
		return errors.New("execution owner watch requires a group and birth")
	}
	group, err := strconv.Atoi(args[0])
	if err != nil || group <= 1 || args[1] == "" {
		return errors.New("invalid execution owner watch group identity")
	}
	syscall.CloseOnExec(3) // Only this process may retain the optional anchor gate.
	var done [1]byte
	_, err = io.ReadFull(pipe, done[:])
	if !errors.Is(err, io.EOF) {
		return err
	}
	birth, err := processBirth(group)
	if errors.Is(err, os.ErrNotExist) || err == nil && birth != args[1] {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect execution owner watch group: %w", err)
	}
	return signalWorkerSession(group, syscall.SIGKILL)
}
