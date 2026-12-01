package myce

import (
	"os"
	"path/filepath"
	"testing"
)

func TestExtensionFilesPublicationRejectsEscapingAncestor(t *testing.T) {
	root, outside, work := t.TempDir(), t.TempDir(), t.TempDir()
	if err := os.Symlink(outside, filepath.Join(root, "results")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(work, "output"), []byte("new"), 0600); err != nil {
		t.Fatal(err)
	}
	j := Job{ID: "job", Attempt: 1, Spec: Spec{After: &PieceDependency{}, Run: RunSpec{Workdir: work}, Outputs: map[string]string{"output": "results"}}}
	if err := (Worker{JobFileRoot: root}).publishExtensionFiles(j, work, t.TempDir()); err == nil {
		t.Fatal("publication followed escaping ancestor")
	}
	files, err := os.ReadDir(outside)
	if err != nil || len(files) != 0 {
		t.Fatalf("publication escaped root: %v, %v", files, err)
	}
}
