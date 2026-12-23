//go:build darwin || linux

package runtime

import (
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"syscall"

	"golang.org/x/sys/unix"
)

// DevCommand gives the dev command a parent that can still reap its
// process group if the harness crashes. The harness holds fd 3 open.
func DevCommand(args []string) (*exec.Cmd, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	return exec.Command(exe, append([]string{childArg, "dev-command"}, args...)...), nil
}

func runDevCommand(args []string) (int, error) {
	control := os.NewFile(3, "dev harness")
	syscall.CloseOnExec(3)
	// Terminal signals can reach the harness and its supervisor together.
	// Stay alive to clean up, without passing an ignored disposition to exec.
	signal.Notify(make(chan os.Signal, 1), syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM)
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if group, err := unix.IoctlGetInt(0, unix.TIOCGPGRP); err == nil && group == syscall.Getpgrp() {
		cmd.SysProcAttr.Foreground = true
		defer func() {
			signal.Ignore(syscall.SIGTTOU)
			unix.IoctlSetPointerInt(0, unix.TIOCSPGRP, group)
		}()
	}
	member := &launchMember{cmd: cmd}
	if err := member.start(); err != nil {
		if cmd.Process != nil { // exec succeeded but acquiring the pidfd failed
			err = errors.Join(err, member.signal(syscall.SIGKILL))
			cmd.Wait()
		}
		return 127, err
	}
	lost := make(chan struct{})
	go func() {
		var buf [1]byte
		_, _ = control.Read(buf[:])
		close(lost)
	}()
	return member.waitDevCommand(lost)
}

// Observe without reaping. The leader reserves the group number through
// the last signal, even when cancellation races normal exit.
func (member *launchMember) waitDevCommand(lost <-chan struct{}) (int, error) {
	defer member.release()
	member.observeAsync()
	select {
	case <-member.done:
	case <-lost:
	}
	stopErr := member.signal(syscall.SIGKILL)
	<-member.done
	stopErr = errors.Join(stopErr, member.confirmSignals())
	waitErr := member.cmd.Wait()
	if err := errors.Join(member.observeErr, stopErr); err != nil {
		return 1, err
	}
	if member.cmd.ProcessState == nil {
		return 1, waitErr
	}
	if ws, ok := member.cmd.ProcessState.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return 128 + int(ws.Signal()), nil
	}
	return exitCode(waitErr), nil
}
