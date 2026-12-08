package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// The seal is the installer's evidence, so only an import every check
// accepted gets one: a production job running in the dump exits 3 and
// leaves none, and so does open production work r6.77 refuses to let the
// cutover drain strand. An unfinished job whose frozen environment the
// export could not read exits 1, and so does a paused production job whose
// input, checkpoint file and marker r6.77's store lacks. An accepted import
// seals the database and the files it copied.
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
	put := func(dir string, data []byte) contract.FileRef {
		s := sha256.Sum256(data)
		ref := contract.FileRef{SHA256: hex.EncodeToString(s[:]), SizeBytes: int64(len(data))}
		os.WriteFile(filepath.Join(dir, "blobs", ref.SHA256), data, 0o600)
		return ref
	}
	put(files, blob)
	// The paused production job's accepted checkpoint (fixture digests).
	ckpt, marker := put(files, []byte("ckpt!")), put(files, []byte("gen"))
	future := time.Now().Add(48 * time.Hour).UTC().Format(time.RFC3339)
	base := strings.NewReplacer(strings.Repeat("a", 64), sha, "2026-12-08T11:01:30Z", future).Replace(string(raw))
	running := strings.Replace(base, `"class":"production","run":{"command":["serve"]},"needs":{"platform":{},"memory_gb":0},"resumable":false},"state":"queued"`,
		`"class":"production","run":{"command":["serve"]},"needs":{"platform":{},"memory_gb":0},"resumable":false},"state":"running"`, 1)
	if running == base {
		t.Fatal("fixture: production job not found")
	}
	// The reviewer's minimal run: the paused production job also names an
	// input, and r6.77's store lacks it and both checkpoint files.
	bare := t.TempDir()
	os.MkdirAll(filepath.Join(bare, "blobs"), 0o700)
	put(bare, blob)
	strandedDump := strings.Replace(base, `"resumable":true,"checkpoint_policy":"local_files"},"state":"paused"`,
		`"resumable":true,"checkpoint_policy":"local_files","files":{"model.cfg":{"sha256":"`+strings.Repeat("7", 64)+`","size_bytes":3}}},"state":"paused"`, 1)
	if strandedDump == base {
		t.Fatal("fixture: paused production job not found")
	}
	ok := summary{Exported: map[string]int{"all": 10}, Machines: 1, Extensions: 1, Parity: 1, Receivers: 1, Observations: 1, Submissions: map[string]int{"proj": 1}}
	// The queued production job's frozen lock bytes are missing from r6.77's
	// store: the export could not hydrate its environment.
	unreadable := ok
	unreadable.EnvironmentUnreadable = []string{"prod0001"}
	refused := ok
	refused.DrainRefusals = append(refused.DrainRefusals, struct {
		Host   string `json:"host"`
		Reason string `json:"reason"`
	}{"host-c", "queued production job prod0001 (project proj) has no other enabled host that can start it"})
	for _, c := range []struct {
		name, dump, files string
		sum               summary
		code              int
		says              string
	}{
		{"production running", running, files, ok, 3, "production prod0001 is running"},
		{"drain refused", base, files, refused, 3, "r6.77 refuses to drain host host-c"},
		{"environment unreadable", base, files, unreadable, 1, "prod0001: r6.77 could not read"},
		{"production missing input and checkpoint", strandedDump, bare, ok, 1, "unfinished production prodpaus needs files"},
		{"accepted", base, files, ok, 0, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			dump, sumPath, root := filepath.Join(dir, "dump.jsonl"), filepath.Join(dir, "summary.json"), filepath.Join(dir, "v7")
			os.WriteFile(dump, []byte(c.dump), 0o600)
			sum677, _ := json.Marshal(c.sum)
			os.WriteFile(sumPath, sum677, 0o600)
			stdout := os.Stdout
			r, w, _ := os.Pipe()
			read := make(chan []byte)
			go func() { b, _ := io.ReadAll(r); read <- b }()
			os.Stdout = w
			code, err := run(dump, sumPath, c.files, root, dir, time.Hour, false)
			w.Close()
			os.Stdout = stdout
			out := string(<-read)
			if code != c.code || !strings.Contains(out, c.says) {
				t.Fatalf("exit %d (%v), want %d saying %q:\n%s", code, err, c.code, c.says, out)
			}
			data, err := os.ReadFile(contract.ImportMarker(filepath.Join(root, "queue.db")))
			if c.code != 0 {
				if err == nil {
					t.Fatal("a rejected import was sealed")
				}
				return
			}
			var e contract.ImportEvidence
			if err != nil || json.Unmarshal(data, &e) != nil || len(e.Files) != 3 {
				t.Fatalf("evidence %s %v", data, err)
			}
			for _, want := range []contract.FileRef{{SHA256: sha, SizeBytes: 4}, ckpt, marker} {
				found := false
				for _, f := range e.Files {
					found = found || f == want
				}
				if !found {
					t.Fatalf("evidence %s lacks %v", data, want)
				}
			}
		})
	}
}
