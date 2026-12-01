package main

import (
	"context"
	"errors"
	"io"
	"os"
	"time"

	"mycelium/internal/authoring"
	"mycelium/internal/cli"
	"mycelium/internal/myce"
	"mycelium/internal/submission"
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
	var submitRefusal *submission.Refusal
	if errors.As(err, &submitRefusal) {
		return submitRefusal.ExitCode()
	}
	var devExit *myce.DevCommandExit
	if errors.As(err, &devExit) {
		return devExit.Code
	}
	var e *exitError
	if errors.As(err, &e) {
		return e.code
	}
	return 1
}
func waitError(code int, message string) error { return &exitError{code, errors.New(message)} }

func waitCommand(ctx context.Context, args []string, out, errOut io.Writer) error {
	command := queueCLI(out, errOut, false)
	command.ParentContext = func(ctx context.Context) (context.Context, context.CancelFunc) {
		return myce.ContextUntilParentExit(ctx, os.Getppid(), time.Second, os.Getppid)
	}
	_, err := command.Dispatch(ctx, "wait", args)
	return err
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
