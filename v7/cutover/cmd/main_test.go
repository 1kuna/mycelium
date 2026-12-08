package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// The seal is the installer's evidence, so only an import every check
// accepted gets one: a production job running in the dump exits 3 and
// leaves none. An accepted import seals the database and the files it copied.
func TestSealOnlyAcceptedImport(t *testing.T) {
	raw, err := os.ReadFile("../testdata/r677.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	blob := []byte("blob")
	sum := sha256.Sum256(blob)
	sha := hex.EncodeToString(sum[:])
	files := t.TempDir()
	os.MkdirAll(filepath.Join(files, "blobs"), 0o700)
	os.WriteFile(filepath.Join(files, "blobs", sha), blob, 0o600)
	future := time.Now().Add(48 * time.Hour).UTC().Format(time.RFC3339)
	base := strings.NewReplacer(strings.Repeat("a", 64), sha, "2026-12-08T11:01:30Z", future).Replace(string(raw))
	running := strings.Replace(base, `"class":"production","run":{"command":["serve"]},"needs":{"platform":{},"memory_gb":0},"resumable":false},"state":"queued"`,
		`"class":"production","run":{"command":["serve"]},"needs":{"platform":{},"memory_gb":0},"resumable":false},"state":"running"`, 1)
	if running == base {
		t.Fatal("fixture: production job not found")
	}
	sum677, _ := json.Marshal(summary{Exported: map[string]int{"all": 10}, Machines: 1, Extensions: 1, Parity: 1, Receivers: 1, Observations: 1, Submissions: map[string]int{"proj": 1}})
	for _, c := range []struct {
		name, dump string
		code       int
	}{{"production running", running, 3}, {"accepted", base, 0}} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			dump, sumPath, root := filepath.Join(dir, "dump.jsonl"), filepath.Join(dir, "summary.json"), filepath.Join(dir, "v7")
			os.WriteFile(dump, []byte(c.dump), 0o600)
			os.WriteFile(sumPath, sum677, 0o600)
			code, err := run(dump, sumPath, files, root, dir, time.Hour, false)
			if code != c.code {
				t.Fatalf("exit %d (%v), want %d", code, err, c.code)
			}
			data, err := os.ReadFile(contract.ImportMarker(filepath.Join(root, "queue.db")))
			if c.code != 0 {
				if err == nil {
					t.Fatal("a rejected import was sealed")
				}
				return
			}
			var e contract.ImportEvidence
			if err != nil || json.Unmarshal(data, &e) != nil || len(e.Files) != 1 || e.Files[0] != (contract.FileRef{SHA256: sha, SizeBytes: 4}) {
				t.Fatalf("evidence %s %v", data, err)
			}
		})
	}
}
