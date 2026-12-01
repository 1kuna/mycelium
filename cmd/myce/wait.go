package main

import (
	"errors"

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
	var coded interface{ ExitCode() int }
	if errors.As(err, &coded) {
		return coded.ExitCode()
	}
	var devExit *myce.DevCommandExit
	if errors.As(err, &devExit) {
		return devExit.Code
	}
	return 1
}
func waitError(code int, message string) error { return &exitError{code, errors.New(message)} }
