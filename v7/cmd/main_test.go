package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestQueueCheckFileStoreUsesStartupValidation(t *testing.T) {
	for _, tc := range []struct {
		name, contents, problem string
	}{
		{name: "valid", contents: `{"nas_copy_bytes_per_second": 1000000}`},
		{name: "negative", contents: `{"nas_copy_bytes_per_second": -1}`, problem: "must be nonnegative"},
		{name: "non-numeric", contents: `{"nas_copy_bytes_per_second": "slow"}`, problem: "nas_copy_bytes_per_second"},
		{name: "out of range", contents: `{"nas_copy_bytes_per_second": 9223372036854775808}`, problem: "nas_copy_bytes_per_second"},
		{name: "missing", problem: "candidate.json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := filepath.Join(t.TempDir(), "unopened", "queue.db")
			candidate := filepath.Join(t.TempDir(), "candidate.json")
			if tc.contents != "" {
				if err := os.WriteFile(candidate, []byte(tc.contents), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			var out, errOut bytes.Buffer
			code := run([]string{"queue", "check-file-store", "--db", db, "--candidate", candidate}, strings.NewReader(""), &out, &errOut)
			if tc.problem == "" {
				if code != 0 || !strings.Contains(out.String(), "configuration verified") {
					t.Fatalf("preflight exit %d, stdout %q, stderr %q", code, &out, &errOut)
				}
			} else if code == 0 || out.Len() != 0 || !strings.Contains(errOut.String(), tc.problem) {
				t.Fatalf("preflight exit %d, stdout %q, stderr %q; want error containing %q", code, &out, &errOut, tc.problem)
			}
			if _, err := os.Stat(filepath.Dir(db)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("preflight touched the destination database directory: %v", err)
			}
		})
	}
}

func TestQueueCheckStorageExcludesHostsBeforeProbing(t *testing.T) {
	for _, candidate := range []string{
		`{"Worker":{"role":"interactive"},"Roots":[{"Role":"store"}]}`,
		`{"Worker":{"role":"node"},"InteractiveReserveGB":12,"Roots":[{"Role":"offer"}]}`,
		`{"Worker":{"role":"services","storage_role":"no-retained-data"},"Roots":[{"Role":"share"}]}`,
	} {
		var out, errOut bytes.Buffer
		code := run([]string{"queue", "check-storage", "--inventory"}, strings.NewReader(`{"Candidate":`+candidate+`}`), &out, &errOut)
		if code == 0 || out.Len() != 0 || !strings.Contains(errOut.String(), "no retained data") {
			t.Fatalf("exit %d: %q %q", code, out.String(), errOut.String())
		}
	}
}

func TestQueueUpgradeDryRun(t *testing.T) {
	dir := t.TempDir()
	var out bytes.Buffer
	if code := run([]string{"queue", "upgrade", "--dry-run", dir}, nil, &out, &out); code == 0 {
		t.Fatal("accepted missing backup")
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 0 {
		t.Fatalf("rehearsal wrote to source: %v %v", files, err)
	}
}
