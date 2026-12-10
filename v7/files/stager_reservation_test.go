package files

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestInputTransferReservationBlocksCopy(t *testing.T) {
	root := t.TempDir()
	s := NewSweeper().(*sweeper)
	var free atomic.Uint64
	free.Store(50 * gib)
	s.disk = func(string) (uint64, uint64, error) { return free.Load(), 1000 * gib, nil }
	stager := NewStager(filepath.Join(root, "cache"), "", nil, s)
	work := filepath.Join(root, "work")
	if err := os.Mkdir(work, 0700); err != nil {
		t.Fatal(err)
	}
	entered, finish, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	defer func() {
		close(finish)
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	go func() {
		ref := contract.FileRef{SHA256: strings.Repeat("a", 64), SizeBytes: 6 * int64(gib)}
		_, _, err := stager.file(t.Context(), ref, work, func(path string) error {
			close(entered)
			<-finish
			return os.WriteFile(path, nil, 0600)
		})
		done <- err
	}()
	select {
	case <-entered:
	case err := <-done:
		done <- err
		t.Fatalf("staging did not reach transfer: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	r, err := s.Reserve(ctx, root, 6*gib)
	if r != nil {
		r.Release()
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("copy should wait for the staged transfer: %v", err)
	}
}
