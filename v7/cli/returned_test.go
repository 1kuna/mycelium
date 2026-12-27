package cli

import (
	"archive/tar"
	"bytes"
	"strings"
	"testing"

	"mycelium/v7/author"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func TestReturnedFilesExplainGitIgnoredOutputs(t *testing.T) {
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	content := "reports/\nrun notes.txt\n"
	if err := writer.WriteHeader(&tar.Header{Name: ".myce-left", Size: int64(len(content)), Mode: 0600}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	f, url := newFake(t)
	result := f.put(archive.String())
	c, err := client.New(client.Config{Queue: url, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	job := contract.Job{OutputRefs: contract.FileManifest{author.WrittenFiles: result}}
	note, err := bringBack(t.Context(), c, "job", []ran{{job: job}}, t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Git ignores them", "reports/", "run notes.txt", "add --output for each file or folder you want back", "Keep the trailing slash for folders"} {
		if !strings.Contains(note, want) {
			t.Errorf("note %q does not contain %q", note, want)
		}
	}
}
