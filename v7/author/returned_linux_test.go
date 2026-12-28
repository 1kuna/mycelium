package author

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

func TestLandContinuesPastRunningProgram(t *testing.T) {
	// Linux refuses a write-open on an executing binary. Keep cat running
	// on a pipe until both returned files have been handled.
	binary, err := os.ReadFile("/bin/cat")
	if err != nil {
		t.Fatal(err)
	}
	dir, _ := checkout(t, map[string]string{"bin/server": string(binary)})
	t.Chdir(dir)
	if err := os.Chmod("bin/server", 0755); err != nil {
		t.Fatal(err)
	}
	_, sent, err := worktree(t.Context(), dir, source{}, false)
	if err != nil {
		t.Fatal(err)
	}
	receiptDir := filepath.Join(".mycelium", "receipts", "busy")
	if err := os.MkdirAll(receiptDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(filepath.Join(receiptDir, "receipt.json"), receipt{JobID: "busy", Source: sent}); err != nil {
		t.Fatal(err)
	}
	work := t.TempDir()
	writeFiles(t, work, map[string]string{"bin/server": "rebuilt", "report": "complete"})
	archive := filepath.Join(work, "result.tar")
	if out, err := exec.Command("tar", "-C", work, "-cf", archive, "bin/server", "report").CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	cmd := exec.Command("./bin/server")
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { input.Close(); cmd.Wait() }()
	l, err := Land(t.Context(), "busy", map[string]string{"": archive}, false)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(l.Locked, []string{"bin/server"}) || !slices.Equal(l.Files, []string{"report"}) {
		t.Fatalf("landed: %+v", l)
	}
	for file, want := range map[string][]byte{"bin/server": binary, filepath.Join(l.Dir, "bin/server"): []byte("rebuilt"), "report": []byte("complete")} {
		if got, err := os.ReadFile(file); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("wrong contents for %s: %v", file, err)
		}
	}
}
