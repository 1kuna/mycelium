package authoring

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/internal/myce"
)

func TestSpecResolveRejectsEscapingInputMappings(t *testing.T) {
	root := t.TempDir()
	input := filepath.Join(root, "input")
	if err := os.WriteFile(input, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, source := range []string{input, "../input"} {
		s := myce.Spec{}
		s.Inputs = map[string]string{"data": source}
		var found SubmitterFindings
		lowerInputs(&s, root, "files-from", &found)
		if len(found.Findings) != 1 || !strings.Contains(found.Findings[0].Problem, "must be relative") || len(s.Inputs) != 0 {
			t.Fatalf("submit/resolve mismatch: %+v", found)
		}
	}
}
