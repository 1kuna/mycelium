package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"syscall"

	"mycelium/v7/localfs"
)

const buildPublicationArg = "__myce_build_publication"

func runBuildPublicationChild() {
	if len(os.Args) != 2 || os.Args[1] != buildPublicationArg {
		return
	}
	if err := runBuildPublication(); err != nil {
		fmt.Fprintln(os.Stderr, "mycelium runtime: build publication:", err)
		os.Exit(125)
	}
	os.Exit(0)
}

type buildPublication struct {
	Dest, Source string
	Replacements map[string][]byte
	Reserve      bool
}

type publicationEvent struct {
	Bytes     int64
	Allocated bool
	Message   string
	Errno     syscall.Errno
}

func publicationError(err error) publicationEvent {
	if err == nil {
		return publicationEvent{}
	}
	result := publicationEvent{Message: err.Error()}
	errors.As(err, &result.Errno)
	return result
}

func (e publicationEvent) err() error {
	if e.Errno != 0 {
		return fmt.Errorf("%s: %w", e.Message, e.Errno)
	}
	if e.Message != "" {
		return errors.New(e.Message)
	}
	return nil
}

// CopyBuildPublication shares the install's class with its filesystem
// helpers. The worker keeps the reservation and authorizes each conversion
// to physical blocks, while the child performs all allocations and writes.
func (r *Runner) CopyBuildPublication(ctx context.Context, weight int, dest, source string, replacements map[string][]byte, reserve func(int64, func() (bool, error)) (bool, error)) error {
	if err := r.init(); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, r.exe, buildPublicationArg)
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	fd, err := r.configureBuildIO(cmd, weight)
	if err != nil {
		return err
	}
	if fd != nil {
		defer fd.Close()
	}
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	defer out.Close()
	cmd.Stderr = os.Stderr
	// Linux ties the death signal to the thread that created the child.
	// Keep that thread alive until the copier has closed its source files.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := cmd.Start(); err != nil {
		return err
	}
	plan := buildPublication{Dest: dest, Source: source, Replacements: replacements, Reserve: reserve != nil}
	err = supervisePublication(json.NewEncoder(in), json.NewDecoder(out), plan, reserve)
	in.Close()
	_, _ = io.Copy(io.Discard, out)
	waitErr := cmd.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return errors.Join(err, waitErr)
}

func supervisePublication(send *json.Encoder, recv *json.Decoder, plan buildPublication, reserve func(int64, func() (bool, error)) (bool, error)) error {
	if err := send.Encode(plan); err != nil {
		return err
	}
	for {
		var event publicationEvent
		if err := recv.Decode(&event); err != nil {
			return fmt.Errorf("build publication response: %w", err)
		}
		if event.Bytes == 0 {
			return event.err()
		}
		if reserve == nil || event.Bytes < 0 {
			return errors.New("invalid build publication allocation request")
		}
		if _, err := reserve(event.Bytes, func() (bool, error) {
			if err := send.Encode(true); err != nil {
				return false, err
			}
			var result publicationEvent
			if err := recv.Decode(&result); err != nil {
				return false, err
			}
			return result.Allocated, result.err()
		}); err != nil {
			return err
		}
	}
}

func runBuildPublication() error {
	recv, send := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	var plan buildPublication
	if err := recv.Decode(&plan); err != nil {
		return err
	}
	var allocate func(*os.File, int64) (bool, error)
	if plan.Reserve {
		allocate = func(file *os.File, size int64) (bool, error) {
			if err := send.Encode(publicationEvent{Bytes: size}); err != nil {
				return false, err
			}
			var allowed bool
			if err := recv.Decode(&allowed); err != nil {
				return false, err
			}
			if !allowed {
				return false, errors.New("build publication allocation refused")
			}
			ok, err := localfs.Preallocate(file, size)
			result := publicationError(err)
			result.Allocated = ok
			return ok, errors.Join(err, send.Encode(result))
		}
	}
	err := localfs.CopyDiskTree(context.Background(), plan.Dest, os.DirFS(plan.Source), plan.Replacements, allocate)
	return send.Encode(publicationError(err))
}
