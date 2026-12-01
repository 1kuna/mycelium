package myce

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStageLocalInputsRejectsEscapingSymlink(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "inputs")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(parent, "outside"), []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../outside", filepath.Join(root, "selected")); err != nil {
		t.Fatal(err)
	}
	spec := Spec{Inputs: map[string]string{"payload": "selected"}}
	err := (Client{}).StageLocalInputs(t.Context(), &spec, root)
	if err == nil || !strings.Contains(err.Error(), "escapes files-from folder") || spec.Files != nil || spec.Inputs["payload"] != "selected" {
		t.Fatalf("escaping path changed the submission: %+v (%v)", spec, err)
	}
}
