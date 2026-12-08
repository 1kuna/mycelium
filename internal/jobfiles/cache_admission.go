package jobfiles

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

func (c Cache) entryKey(hash string) string { return c.LockKey + "-" + hash }

func (c Cache) withAdmission(ctx context.Context, f func() error) error {
	return c.withMetadata(ctx, c.LockKey+".admission", f)
}

func (c Cache) withMetadata(ctx context.Context, key string, f func() error) error {
	lock, err := c.lock(ctx, key, syscall.LOCK_EX, true)
	if err != nil {
		return err
	}
	defer lock.Close()
	return f()
}

func (c Cache) lock(ctx context.Context, name string, mode int, wait bool) (*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(c.LockDir, name), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	for {
		err := syscall.Flock(int(f.Fd()), mode|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if err != syscall.EWOULDBLOCK && err != syscall.EAGAIN {
			return nil, errors.Join(err, f.Close())
		}
		if !wait {
			return nil, f.Close()
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(ctx.Err(), f.Close())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// admit publishes the partial download. The disk ledger (Reserve) already
// admitted its bytes above the floor and evicted what nobody uses; the cache
// has no size of its own.
func (c Cache) admit(ref Ref) error {
	partial := filepath.Join(c.Dir, ref.SHA256+".partial")
	if info, err := os.Lstat(partial); err == nil && (!info.Mode().IsRegular() || info.Size() > ref.SizeBytes) {
		return ErrIntegrity
	}
	f, err := os.OpenFile(partial, os.O_CREATE|os.O_RDONLY|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	return f.Close()
}
