package startup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"
	"testing"
	"testing/synctest"
)

type sqliteError int

func (e sqliteError) Error() string { return "sqlite" }
func (e sqliteError) Code() int     { return int(e) }

type lastingError struct{}

func (lastingError) Error() string { return "damaged" }
func (lastingError) Lasting() bool { return true }

func TestWaitRetriesOnlyWhatPasses(t *testing.T) {
	for _, tc := range []struct {
		err     error
		passing bool
	}{
		{&os.PathError{Op: "mkdir", Path: "/late", Err: syscall.EROFS}, true},
		{fmt.Errorf("open: %w", syscall.ENOSPC), true},
		{syscall.EWOULDBLOCK, true},
		{syscall.EADDRINUSE, true},
		{sqliteError(5 | 1<<8), true}, // SQLITE_BUSY_RECOVERY
		{sqliteError(11), false},      // corrupt
		{fmt.Errorf("%w: %w", lastingError{}, sqliteError(10)), false},
		{errors.Join(syscall.ENOSPC, lastingError{}), false},
		{os.ErrNotExist, false},
		{os.ErrPermission, false},
		{errors.New("read installed configuration: unexpected end of JSON input"), false},
	} {
		synctest.Test(t, func(t *testing.T) {
			tries := 0
			err := Wait(t.Context(), "a test", func() error {
				if tries++; tries < 6 {
					return tc.err
				}
				return nil
			})
			if tc.passing && (err != nil || tries != 6) || !tc.passing && (tries != 1 || !errors.Is(err, tc.err)) {
				t.Errorf("%v: %d tries, ended with %v", tc.err, tries, err)
			}
		})
	}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if err := Wait(ctx, "a test", func() error { return syscall.ENOSPC }); !errors.Is(err, context.Canceled) {
		t.Errorf("a stopped wait returned %v", err)
	}
}
