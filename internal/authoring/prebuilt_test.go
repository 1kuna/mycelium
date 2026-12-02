package authoring

import (
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/internal/jobfiles"
	"mycelium/internal/myce"
)

func TestEntryOSOnlyPrebuiltError(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "source"), 0700); err != nil {
		t.Fatal(err)
	}
	// A native amd64 ELF payload, without a compiler or a runnable Linux host.
	data := make([]byte, 64)
	copy(data, "\x7fELF\x02\x01\x01")
	binary.LittleEndian.PutUint16(data[16:], 2)
	binary.LittleEndian.PutUint16(data[18:], 62)
	binary.LittleEndian.PutUint32(data[20:], 1)
	binary.LittleEndian.PutUint16(data[52:], 64)
	if err := os.WriteFile(filepath.Join(root, "source", "program"), data, 0700); err != nil {
		t.Fatal(err)
	}
	p := SelectedEntry{Spec: myce.Spec{Name: "binary", Project: "test", Class: "experiment", Targets: []myce.ExecutionTarget{{OS: "linux"}}, Run: myce.RunSpec{Command: []string{"./program"}}}, Source: jobfiles.Source{Directory: "source"}, Check: []string{"true"}}
	plan, err := PlanSubmission(t.Context(), root, p, []byte("binary-fixture"), nil, nil, SubmissionOverrides{}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	key, err := plan.Identify(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	_, err = plan.Freeze(t.Context(), t.TempDir(), key)
	if err == nil || !strings.Contains(err.Error(), "declare portable: true if this runs on any arch, or name the arch") || strings.Contains(err.Error(), root) {
		t.Fatalf("freeze lost actionable or sanitized reason: %v", err)
	}
}
