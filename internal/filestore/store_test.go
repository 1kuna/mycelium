package filestore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPublishVerifiedBlob(t *testing.T) {
	store := Store{Dir: t.TempDir()}
	root, err := os.OpenRoot(store.Dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	payload := "verified payload"
	ref, err := Copy(t.Context(), io.Discard, strings.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatal(err)
	}
	if err := put(t.Context(), root, ref, strings.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	first, err := store.Open(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()

	for _, input := range []string{payload[:3], payload + "!", strings.Repeat("x", len(payload))} {
		if err := put(t.Context(), root, ref, strings.NewReader(input)); !errors.Is(err, ErrIntegrity) {
			t.Fatalf("wrong bytes %q returned %v", input, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := put(ctx, root, ref, strings.NewReader(payload)); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled write:", err)
	}
	second, err := store.Open(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	for _, file := range []*os.File{first, second} {
		got, err := io.ReadAll(file)
		if err != nil || string(got) != payload {
			t.Fatalf("open blob read %q, %v", got, err)
		}
	}
	entries, err := os.ReadDir(store.Dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != ref.SHA256 {
		t.Fatal("publication left staging files:", entries, err)
	}
	if err := os.WriteFile(filepath.Join(store.Dir, ref.SHA256), bytes.Repeat([]byte{'x'}, len(payload)), 0600); err != nil {
		t.Fatal(err)
	}
	if f, err := store.Open(t.Context(), ref); !errors.Is(err, ErrIntegrity) {
		if f != nil {
			f.Close()
		}
		t.Fatal("corrupted blob open:", err)
	}
}

func TestOpenRegularRejectsSymlinks(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "actual"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "actual", "file"), []byte("payload"), 0600); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{"link": "actual", "file": "actual/file"} {
		if err := os.Symlink(target, filepath.Join(dir, link)); err != nil {
			t.Fatal(err)
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	for _, name := range []string{"file", "link/file", "actual/../file", "../file"} {
		if file, err := OpenRegular(root, name); err == nil {
			file.Close()
			t.Fatalf("opened %q", name)
		}
	}
}
