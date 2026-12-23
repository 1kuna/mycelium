// Package startup keeps a role in its process while something it needs to
// start is slow, busy or missing for now.
package startup

import (
	"context"
	"errors"
	"log"
	"syscall"
	"time"

	"mycelium/v7/localfs"
)

// Passing reports an error that clears without a change to this install: a full
// disk, a held lock or port, a share or network that isn't there yet. A
// missing or unreadable file, a refused permission and bad data don't. An error
// can say so itself with Lasting, whatever caused it.
func Passing(err error) bool {
	var known interface{ Lasting() bool }
	if errors.As(err, &known) && known.Lasting() {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || localfs.LockBusy(err) || passingHost(err) {
		return true
	}
	for _, e := range []error{syscall.EAGAIN, syscall.EINTR, syscall.EIO, syscall.EBUSY, syscall.ENODEV, syscall.ENXIO,
		syscall.ENFILE, syscall.EMFILE, syscall.ENOSPC, syscall.EROFS, syscall.ENOMEM, syscall.ETIMEDOUT, syscall.EADDRINUSE,
		syscall.EADDRNOTAVAIL, syscall.ENETDOWN, syscall.ENETUNREACH, syscall.EHOSTUNREACH, syscall.ENOTCONN} {
		if errors.Is(err, e) {
			return true
		}
	}
	var sqlite interface{ Code() int }
	if errors.As(err, &sqlite) {
		switch sqlite.Code() & 0xff {
		case 5, 6, 10, 13: // busy, locked, I/O error, disk full
			return true
		}
	}
	return false
}

const longestPause = 15 * time.Second

// Wait runs step until it succeeds or fails for good. what names what the role
// is waiting for, in its log. It returns ctx's error once ctx ends.
func Wait(ctx context.Context, what string, step func() error) error {
	return wait(ctx, what, Passing, step)
}

// WaitAny also waits out errors it can't name.
func WaitAny(ctx context.Context, what string, step func() error) error {
	return wait(ctx, what, func(error) bool { return true }, step)
}

func wait(ctx context.Context, what string, passing func(error) bool, step func() error) error {
	said := ""
	for pause := time.Second; ; pause = min(2*pause, longestPause) {
		err := step()
		if err == nil {
			if said != "" {
				log.Printf("start: %s is ready", what)
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !passing(err) {
			return err
		}
		if text := err.Error(); text != said {
			said = text
			log.Printf("start: waiting for %s, trying again until it is there: %v", what, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
}
