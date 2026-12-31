package author

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestReturnKeepsNewerResultWhenOlderReceiptArrivesLate(t *testing.T) {
	root, _ := checkout(t, map[string]string{"tracked": "original"})
	t.Chdir(root)
	_, sent, err := worktree(t.Context(), root, source{}, false)
	if err != nil {
		t.Fatal(err)
	}
	freeze := func(key string, asked time.Time) string {
		t.Helper()
		dir := filepath.Join(".mycelium", "receipts", key)
		path := filepath.Join(dir, "receipt.json")
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := writeJSON(path, receipt{Key: key, Source: sent}); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, asked, asked); err != nil {
			t.Fatal(err)
		}
		return path
	}
	land := func(key, contents string) Landed {
		t.Helper()
		dir := t.TempDir()
		writeFiles(t, dir, map[string]string{"answer": contents})
		archive := filepath.Join(dir, "return.tar")
		if out, err := exec.Command("tar", "-C", dir, "-cf", archive, "answer").CombinedOutput(); err != nil {
			t.Fatalf("tar: %v (%s)", err, out)
		}
		got, err := Land(t.Context(), key, map[string]string{"": archive}, false)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	now := time.Now()
	first := freeze("first", now.Add(-2*time.Hour))
	second := freeze("second", now.Add(-time.Hour))
	if err := RecordJob(second, contract.Job{ID: "second"}); err != nil {
		t.Fatal(err)
	}
	land("second", "newer")
	if err := RecordJob(first, contract.Job{ID: "first"}); err != nil {
		t.Fatal(err)
	}
	got := land("first", "older")
	if answer, err := os.ReadFile("answer"); err != nil || string(answer) != "newer" {
		t.Fatalf("late first acknowledgement replaced the newer result: answer = %q, %v; landed %+v", answer, err, got)
	}
	if answer, err := os.ReadFile(filepath.Join(got.Dir, "answer")); err != nil || string(answer) != "older" {
		t.Fatalf("older result was not kept aside: %q, %v", answer, err)
	}
}
