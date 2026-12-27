//go:build darwin || linux

package files

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

func TestExpiredEnvironmentImageReadPreservesReplacement(t *testing.T) {
	q := newQueueSide(t)
	path := q.store.environmentImagePath(strings.Repeat("a", 64))
	old := contract.EnvironmentImage{Archive: refOf([]byte("expired archive"))}
	oldData, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	replacement := contract.EnvironmentImage{Archive: refOf([]byte("replacement archive"))}
	q.storeBytes(t, []byte("replacement archive"))
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	// Pause the reader with the old record open so a new publication can
	// replace its directory entry before it checks the old archive.
	if err := unix.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, _, err := q.store.environmentImage(t.Context(), path)
		done <- err
	}()
	writer, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if err := q.store.putEnvironmentImage(path, replacement); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(oldData); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("image lookup did not finish")
	}
	got, found, err := q.store.environmentImage(t.Context(), path)
	if err != nil || !found || got.Archive != replacement.Archive {
		t.Fatalf("replacement image = %+v, %v, %v", got, found, err)
	}
}
