package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"time"

	"mycelium/internal/authoring"
	"mycelium/internal/cli"
	"mycelium/internal/myce"
)

// Preserve the other commands' exit behavior while giving wait a shell contract.
type exitError struct {
	code int
	err  error
}

func (e *exitError) Error() string { return e.err.Error() }
func (e *exitError) ExitCode() int { return e.code }
func (e *exitError) Unwrap() error { return e.err }
func exitCode(err error) int {
	if err == nil {
		return 0
	}
	if errors.Is(err, myce.ErrMemoryCeilingsRequired) {
		return 78
	}
	var queueErr *cli.ExitError
	if errors.As(err, &queueErr) {
		return queueErr.Code
	}
	var refusal *authoring.SubmissionRefusal
	if errors.As(err, &refusal) {
		return refusal.ExitCode()
	}
	var e *exitError
	if errors.As(err, &e) {
		return e.code
	}
	return 1
}
func waitError(code int, message string) error { return &exitError{code, errors.New(message)} }

func waitCommand(ctx context.Context, args []string, out, errOut io.Writer) error {
	for _, option := range []string{"--observer-status", "--observer-arms", "--observer-retire", "--observer-dir"} {
		if hasEnrollmentFlag(args, option) || hasEnrollmentFlag(args, option[1:]) {
			return observerCommand(ctx, args, out, errOut)
		}
	}
	command := queueCLI(out, errOut, false)
	command.ParentContext = func(ctx context.Context) (context.Context, context.CancelFunc) {
		return waitParentContext(ctx, os.Getppid(), time.Second, os.Getppid)
	}
	_, err := command.Dispatch(ctx, "wait", args)
	return err
}

func observerCommand(ctx context.Context, args []string, out, errOut io.Writer) error {
	f := flag.NewFlagSet("wait", flag.ContinueOnError)
	f.SetOutput(errOut)
	observerStatus := f.Bool("observer-status", false, "show private local completion-observer diagnostics")
	observerArms := f.Bool("observer-arms", false, "list private local observer arms")
	observerRetire := f.Bool("observer-retire", false, "retire one settled terminal observer arm by snapshot ID")
	observerDir := f.String("observer-dir", "", "private shared profile observer registry")
	detached := f.Bool("detached", false, "continue after parent exit")
	if err := parseJobFlags(f, args); err != nil {
		return &exitError{2, err}
	}
	ids := f.Args()
	if *observerArms || *observerRetire {
		if *observerStatus || (*observerArms && *observerRetire) || (*observerArms && len(ids) != 0) || (*observerRetire && len(ids) != 1) || *detached {
			return waitError(2, "usage: myce wait --observer-arms or myce wait --observer-retire <snapshot-id>")
		}
	}
	if *observerStatus || *observerArms || *observerRetire {
		root := *observerDir
		if root == "" {
			var err error
			root, err = sharedProfileRoot()
			if err != nil {
				return err
			}
		}
		switch {
		case *observerArms:
			return observerArmsCommand(root, out)
		case *observerRetire:
			return retireObserverArm(root, ids[0], out)
		default:
			return observerStatusCommand(root, out)
		}
	}
	if !*detached {
		var cancel context.CancelFunc
		ctx, cancel = waitParentContext(ctx, os.Getppid(), time.Second, os.Getppid)
		defer cancel()
	}
	if *observerDir != "" {
		return waitSharedProfiles(ctx, *observerDir)
	}
	return waitError(2, "wait observer command requires a registry")
}

func waitPause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
