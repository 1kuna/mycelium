package dev

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

type coldRetryClock struct {
	*contract.FakeClock
	armed chan struct{}
}

func (c coldRetryClock) After(delay time.Duration) <-chan time.Time {
	timer := c.FakeClock.After(delay)
	if delay == time.Minute {
		c.armed <- struct{}{}
	}
	return timer
}

func TestMountedColdTierDemotesWithPacingDisabled(t *testing.T) {
	const mount = "/dev/shm"
	for _, tc := range []struct{ name, rate string }{
		{"omitted", ""},
		{"zero", `, "nas_copy_bytes_per_second": 0`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cold, err := os.MkdirTemp(mount, "myce-cold-test-")
			if os.IsNotExist(err) || os.IsPermission(err) {
				t.Skipf("no writable test mount: %v", err)
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(cold) })
			hot := t.TempDir()
			db := filepath.Join(hot, "queue.db")
			config := fmt.Sprintf(`{"mount": %q, "root": %q, "min_free_bytes": 1%s}`, mount, cold, tc.rate)
			if err := os.WriteFile(filepath.Join(hot, contract.FileStoreConfigName), []byte(config), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := ReadFileStoreConfig(db)
			if err != nil {
				t.Fatal(err)
			}
			clock := coldRetryClock{contract.NewFakeClock(time.Now()), make(chan struct{}, 2)}
			n, err := NewQueue(QueueConfig{DB: db, FileStore: cfg, Clock: clock})
			if err != nil {
				t.Fatal(err)
			}
			defer n.Close()

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			contents := strings.Repeat("x", 4096)
			ref := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(contents))), SizeBytes: int64(len(contents))}
			if err := n.Blobs.Put(ctx, strings.NewReader(contents), ref); err != nil {
				t.Fatal(err)
			}
			// Request the maximum upload the hot volume could hold if empty.
			// Its refusal sets reclaim demand without writing any bytes.
			_, total, err := localfs.Usage(hot)
			if err != nil {
				t.Fatal(err)
			}
			pressure := contract.FileRef{SHA256: strings.Repeat("f", 64), SizeBytes: int64(total - files.Floor(total))}
			var refusal *contract.APIError
			if err := n.Blobs.Put(ctx, strings.NewReader(""), pressure); !errors.As(err, &refusal) ||
				refusal.Code != contract.CodeFileStoreCapacity || n.store.Demand() == 0 {
				t.Fatalf("upload did not create reclaim demand: %v", err)
			}

			done := make(chan struct{})
			go func() {
				defer close(done)
				n.cold.Run(ctx, func() bool { return false })
			}()
			defer func() { cancel(); <-done }()
			awaitPass := func() {
				t.Helper()
				select {
				case <-clock.armed:
				case <-ctx.Done():
					t.Fatal("cold tier did not finish its pass")
				}
			}
			// The stored file wakes a second pass at once. Both must end before
			// time moves, or the next wait can end before the aged pass starts.
			awaitPass()
			awaitPass()
			blob := filepath.Join("blobs", ref.SHA256[:2], ref.SHA256)
			if _, err := os.Stat(filepath.Join(hot, blob)); err != nil {
				t.Fatalf("hot copy did not survive the aging period: %v", err)
			}
			clock.Advance(time.Hour)
			awaitPass()
			if _, err := os.Stat(filepath.Join(hot, blob)); !os.IsNotExist(err) {
				t.Fatalf("verified hot copy was not demoted: %v", err)
			}
			if data, err := os.ReadFile(filepath.Join(cold, blob)); err != nil || string(data) != contents {
				t.Fatalf("cold copy length = %d, %v", len(data), err)
			}
		})
	}
}
