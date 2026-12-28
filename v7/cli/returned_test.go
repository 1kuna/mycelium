package cli

import (
	"archive/tar"
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/author"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func TestReturnedFilesExplainGitIgnoredOutputs(t *testing.T) {
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	const omitted = "Left out data.bin (123456789 bytes). To get it, rerun with --output data.bin"
	content := "reports/\nrun notes.txt\n/myce/" + omitted + "\n"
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
	for _, want := range []string{omitted, "Git ignores them", "reports/", "run notes.txt", "add --output for each file or folder you want back", "Keep the trailing slash for folders"} {
		if !strings.Contains(note, want) {
			t.Errorf("note %q does not contain %q", note, want)
		}
	}
	j := contract.Job{ID: jobID}
	succeed(f, map[string]string{author.WrittenFiles: archive.String()})(&j)
	f.add(j)
	_, diagnostic, code := runCLI(t, url, "", "result", j.ID, "--out", t.TempDir())
	if code != 0 || strings.TrimSpace(diagnostic) != omitted {
		t.Fatalf("result exited %d with %q", code, diagnostic)
	}
}

func TestProjectSizeWarningOnce(t *testing.T) {
	t.Chdir(project(t))
	for _, tc := range []struct {
		args []string
		want int
	}{
		{[]string{"--output", "log.txt", "--", "echo", "{}", ":::", "one", "two"}, 1},
		{[]string{"--portable", "--output", "log.txt", "--", "echo", "one"}, 0},
		{[]string{"--portable=false", "--output", "log.txt", "--", "echo", "one"}, 0},
		{[]string{"--", "echo", "one"}, 0},
	} {
		f, url := newFake(t)
		f.resolveEligible = true
		_, note, code := runCLI(t, url, "", append([]string{"run", "--id-only"}, tc.args...)...)
		if code != 0 || strings.Count(note, "100 MiB") != tc.want {
			t.Errorf("%v: exit %d, %s", tc.args, code, note)
		}
	}
}

func TestReturnVerifiesPaddingBeforePublishing(t *testing.T) {
	var b bytes.Buffer
	tw := tar.NewWriter(&b)
	if err := tw.WriteHeader(&tar.Header{Name: "answer", Size: 3, Mode: 0600}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	b.Write(make([]byte, 4096))
	f, url := newFake(t)
	ref := f.put(b.String())
	f.blobs[ref.SHA256][b.Len()-1] = 1
	c, err := client.New(client.Config{Queue: url, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	name := filepath.Join(dir, "answer")
	if err := os.WriteFile(name, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	job := contract.Job{OutputRefs: contract.FileManifest{author.WrittenFiles: ref}}
	if _, err := bringBack(t.Context(), c, "job", []ran{{job: job}}, dir, false); err == nil || !strings.Contains(err.Error(), "verification failed") {
		t.Fatalf("got %v", err)
	}
	if got, err := os.ReadFile(name); err != nil || string(got) != "old" {
		t.Fatalf("published before verification: %q %v", got, err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
		t.Fatalf("staging left behind: %v %v", entries, err)
	}
}
