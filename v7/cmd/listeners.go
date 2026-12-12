package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"time"
)

// The service PID owns the listeners. After the first handoff it supervises
// one queue process at a time. Only that process opens the database.
const (
	queueChild = "MYCE_QUEUE_CHILD"
	candidate  = "candidate"
	resume     = "resume"

	// The child reports readiness and, after it has drained and closed the
	// database, optionally requests another upgrade. EOF means normal stop.
	ready   byte = 'R'
	handoff byte = 'H'
	legacy  byte = 'L'
)

type queueSockets struct {
	files   []*os.File
	binding string
	mode    string
	report  *os.File
}

func (s queueSockets) close() {
	if s.report != nil {
		s.report.Close()
	}
	for _, f := range s.files {
		f.Close()
	}
}

// ExtraFiles are the control pipe at fd 3, plain HTTP at 4 and optional
// joining TLS at 5. Hooks and other children must inherit none of them.
func queueFiles(plain, joining string) (queueSockets, error) {
	mode, old, _ := strings.Cut(os.Getenv(queueChild), "\n")
	os.Unsetenv(queueChild)
	s := queueSockets{binding: plain + "\n" + joining, mode: mode}
	if mode != "" {
		if mode != candidate && mode != resume {
			return queueSockets{}, errors.New("invalid queue handoff mode")
		}
		s.report = inheritedFile(3)
		if s.report == nil {
			return queueSockets{}, errors.New("queue handoff unavailable on this platform")
		}
		if old != s.binding {
			// An operator changed the listening configuration. The supervisor
			// must release the old ports before starting with the new settings.
			_, err := s.report.Write([]byte{legacy})
			s.close()
			return queueSockets{}, err
		}
	}
	for _, addr := range []string{cmp.Or(plain, ":0"), joining} {
		if addr == "" {
			continue
		}
		if s.report != nil {
			s.files = append(s.files, inheritedFile(4+len(s.files)))
			continue
		}
		l, err := net.Listen("tcp", addr)
		if err != nil {
			s.close()
			return queueSockets{}, err
		}
		f, err := l.(*net.TCPListener).File()
		l.Close()
		if err != nil {
			s.close()
			return queueSockets{}, err
		}
		s.files = append(s.files, f)
	}
	return s, nil
}

// Each server gets its own close-on-exec copies. Shutdown closes only those
// copies, so new connections can wait in the kernel during a handoff.
func (s queueSockets) listeners() ([]net.Listener, error) {
	var listeners []net.Listener
	for _, f := range s.files {
		l, err := net.FileListener(f)
		if err != nil {
			for _, open := range listeners {
				open.Close()
			}
			return nil, err
		}
		listeners = append(listeners, l)
	}
	return listeners, nil
}

// The replacement may only accept after the supervisor has installed it.
func confirmQueue(report io.Writer, commit io.Reader) error {
	if _, err := report.Write([]byte{ready}); err != nil {
		return err
	}
	var ack [1]byte
	if _, err := io.ReadFull(commit, ack[:]); err != nil {
		return err
	}
	if ack[0] != ready {
		return errors.New("replacement queue was not installed")
	}
	return nil
}

// supervise is entered only after the local queue has drained and closed.
// A candidate runs from the verified pending file. If it fails before ready,
// the installed binary reopens the queue without retrying that approval.
func (s queueSockets) supervise(ctx context.Context, exe string, args []string) error {
	mode := candidate
	for ctx.Err() == nil {
		action, started, err := s.run(ctx, exe, args, mode)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			if mode != candidate || started {
				return err
			}
			fmt.Fprintln(os.Stderr, "myce queue: replacement failed, resuming installed release:", err)
			os.Remove(exe + ".pending")
			mode = resume
			continue
		}
		switch action {
		case handoff:
			mode = candidate
		case legacy:
			s.close()
			return reexec()
		default:
			return nil
		}
	}
	return nil
}

func (s queueSockets) run(ctx context.Context, exe string, args []string, mode string) (action byte, started bool, err error) {
	read, write, err := os.Pipe()
	if err != nil {
		return 0, false, err
	}
	defer read.Close()
	defer write.Close()
	path := exe
	if mode == candidate {
		path += ".pending"
	}
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.Env = append(os.Environ(), queueChild+"="+mode+"\n"+s.binding)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.ExtraFiles = append([]*os.File{write}, s.files...)
	commit, err := cmd.StdinPipe()
	if err != nil {
		return 0, false, err
	}
	defer commit.Close()
	if err := cmd.Start(); err != nil {
		return 0, false, err
	}
	write.Close()
	// Reap even a hung candidate before another process opens the DB.
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	var msg [1]byte
	if err := read.SetReadDeadline(time.Now().Add(2 * time.Minute)); err != nil {
		return 0, false, err
	}
	if _, err := io.ReadFull(read, msg[:]); err != nil {
		return 0, false, fmt.Errorf("waiting for replacement readiness: %w", err)
	}
	if msg[0] != ready && msg[0] != legacy {
		return 0, false, errors.New("invalid queue readiness signal")
	}
	if mode == candidate {
		if err := os.Rename(path, exe); err != nil {
			return 0, false, err
		}
	}
	if msg[0] == legacy {
		return legacy, true, cmd.Wait()
	}
	if _, err := commit.Write(msg[:]); err != nil {
		return 0, true, err
	}
	if err := cmd.Wait(); err != nil {
		return 0, true, err
	}
	read.SetReadDeadline(time.Time{})
	if _, err := io.ReadFull(read, msg[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return 0, true, nil
		}
		return 0, true, err
	}
	return msg[0], true, nil
}
