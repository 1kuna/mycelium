package myce

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func retentionClient(t *testing.T, q *Queue) Client {
	t.Helper()
	if err := q.ConfigureFileStore(t.TempDir(), 1<<20, true); err != nil {
		t.Fatal(err)
	}
	api := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	t.Cleanup(api.Close)
	return Client{URL: api.URL, Token: "test"}
}

func retentionUpload(t *testing.T, c Client, content string) (string, FileRef) {
	t.Helper()
	return retentionUploadFile(t, func(ctx context.Context, path string, ref FileRef) error { return c.uploadPath(ctx, path, ref, "") }, content)
}

func retentionUploadFile(t *testing.T, upload func(context.Context, string, FileRef) error, content string) (string, FileRef) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "input")
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := IdentifyFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = upload(context.Background(), path, ref); err != nil {
		t.Fatal(err)
	}
	return path, ref
}
