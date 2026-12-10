package env

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"runtime"
	"testing"
)

// A worker under launchd or systemd has no uv on PATH: the build fetches
// the pinned release once, refuses a wrong digest, and reuses the copy.
func TestPinnedToolWhenPathLacksIt(t *testing.T) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	script := []byte("#!/bin/sh\necho uv 0.8.22\n")
	tw.WriteHeader(&tar.Header{Name: "uv-dist/uv", Mode: 0o755, Size: int64(len(script)), Typeflag: tar.TypeReg})
	tw.Write(script)
	tw.Close()
	gz.Close()
	archive := buf.Bytes()
	sum := sha256.Sum256(archive)
	key := runtime.GOOS + "/" + runtime.GOARCH
	old, oldFetch := toolChecksums[key], fetchTool
	t.Cleanup(func() { toolChecksums[key], fetchTool = old, oldFetch })
	fetches := 0
	fetchTool = func(context.Context, string) (io.ReadCloser, error) {
		fetches++
		return io.NopCloser(bytes.NewReader(archive)), nil
	}
	t.Setenv("PATH", t.TempDir())
	c, _, _ := newCache(t)

	toolChecksums[key] = [2]string{"0000000000000000000000000000000000000000000000000000000000000000", old[1]}
	if _, err := c.tool(t.Context(), "uv", os.Getenv("PATH")); err == nil {
		t.Fatal("an archive with the wrong digest was installed")
	}
	toolChecksums[key] = [2]string{hex.EncodeToString(sum[:]), old[1]}
	exe, err := c.tool(t.Context(), "uv", os.Getenv("PATH"))
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(exe); !bytes.Equal(got, script) {
		t.Fatalf("installed %q", got)
	}
	if again, err := c.tool(t.Context(), "uv", os.Getenv("PATH")); err != nil || again != exe || fetches != 2 {
		t.Fatalf("second resolve: %s %v, %d fetches", again, err, fetches)
	}
	if _, err := c.tool(t.Context(), "npm", os.Getenv("PATH")); err == nil {
		t.Fatal("npm has no pinned release and is not on PATH")
	}
}
