package submission

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"mycelium/internal/authoring"
)

func save(path string, value any) error {
	b, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".receipt-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(append(b, '\n')); err != nil {
		f.Close()
		return err
	}
	err = errors.Join(f.Sync(), f.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
func ReadJSON[T any](path string, value *T) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var next T
	if err := json.Unmarshal(b, &next); err != nil {
		return err
	}
	*value = next
	return nil
}

func Lock(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// submitLockWait bounds waiting for another local submission's preparation
// when the caller set no deadline. The holder keeps the lock through source
// freezing, input upload and submit, so the bound leaves room for large
// uploads; it exists so a hung holder ends in a typed refusal, not a silent
// indefinite wait.
const submitLockWait = 30 * time.Minute

// submitLockPoll is how often a waiter retries the non-blocking lock; flock
// has no cancellable blocking form.
const submitLockPoll = 50 * time.Millisecond

func profileHolderLabel(p authoring.Profile, key string) string {
	label := "myce run pid " + strconv.Itoa(os.Getpid())
	if p.Name != "" {
		label += " (" + p.Name
		if key != "" {
			label += ", key " + key
		}
		label += ")"
	} else if key != "" {
		label += " (key " + key + ")"
	}
	return label
}

// WaitLock takes the checkout's submission lock, waiting while another
// submission prepares. The wait ends at the earliest of the context deadline,
// the job deadline and submitLockWait; only then is the caller refused with
// submission_busy, naming the recorded holder.
func WaitLock(ctx context.Context, path string, jobDeadline *time.Time, holder string, errOut io.Writer) (*os.File, error) {
	bound := time.Now().Add(submitLockWait)
	if d, ok := ctx.Deadline(); ok && d.Before(bound) {
		bound = d
	}
	if jobDeadline != nil && jobDeadline.Before(bound) {
		bound = *jobDeadline
	}
	announced := false
	for {
		lock, err := Lock(path)
		if err == nil {
			// Record the holder for waiters; the lock is the fd's flock, not the bytes.
			if lock.Truncate(0) == nil {
				_, _ = lock.WriteAt([]byte(holder+" since "+time.Now().UTC().Format(time.RFC3339)), 0)
			}
			return lock, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, err
		}
		current := "another local submission"
		if b, e := os.ReadFile(path); e == nil && len(bytes.TrimSpace(b)) > 0 {
			current = string(bytes.TrimSpace(b))
		}
		remaining := time.Until(bound)
		if remaining <= 0 {
			return nil, refuse(75, "submission_busy: this checkout's submission lock is still held by "+current+"; retry once it finishes")
		}
		if !announced {
			fmt.Fprintf(errOut, "waiting for this checkout's submission lock, held by %s (up to %s)\n", current, remaining.Round(time.Second))
			announced = true
		}
		t := time.NewTimer(min(submitLockPoll, remaining))
		select {
		case <-ctx.Done():
			t.Stop()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil, refuse(75, "submission_busy: this checkout's submission lock is still held by "+current+"; retry once it finishes")
			}
			return nil, ctx.Err()
		case <-t.C:
		}
	}
}
