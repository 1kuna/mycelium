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
// input, checkpoint file and marker r6.77's store lacks. A production job
// that needs an after: input r6.77 bound to a NAS path exits 3 as a retired
// format. An accepted import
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
	ok := summary{StateMarker: r677StateMarker, Jobs: 10, Exported: map[string]int{"all": 10}, Machines: 1, Extensions: 1, Parity: 1, Receivers: 1, Observations: 1, Submissions: map[string]int{"proj": 1}}
	// The queued production job's frozen lock bytes are missing from r6.77's
	// store: the export could not hydrate its environment.
	unreadable := ok
	unreadable.EnvironmentUnreadable = []string{"prod0001"}
	refused := ok
	refused.DrainRefusals = append(refused.DrainRefusals, struct {
		Host   string `json:"host"`
		Reason string `json:"reason"`
	}{"host-c", "queued production job prod0001 (project proj) has no other enabled host that can start it"})
	// Jobs an unfinished production job depends on (spec §6.1, the round-6
	// review): a non-production after: upstream, directly or through
	// another, whose input r6.77's store lacks; an upstream the dump lacks;
	// a production fan-out whose finished piece's output, which the parent
	// will settle on, r6.77's store lacks.
	plus := func(lines ...string) string { return base + strings.Join(lines, "\n") + "\n" }
	jobs := func(n int) summary {
		s := ok
		s.Exported = map[string]int{"all": 10 + n}
		return s
	}
	missing := func(c string) string { return strings.Repeat(c, 64) }
	stage := func(id, class, extra string) string {
		return `{"kind":"job","id":"` + id + `","spec":{"name":"` + id + `","project":"proj","priority":"` + class + `","class":"` + class + `","run":{"command":["` + id + `"]},"needs":{"platform":{},"memory_gb":0},"resumable":false` + extra
	}
	upstream := stage("upstrm01", "experiment", `,"files":{"raw.bin":{"sha256":"`+missing("5")+`","size_bytes":3}},"outputs":{"clean.bin":"clean.bin"}},"state":"queued","queued":"2026-12-08T10:00:00Z"}`)
	after := func(id, class, up string) string {
		return stage(id, class, `,"after":{"job":"`+up+`","outputs":{"in.bin":"clean.bin"}}},"state":"queued","queued":"2026-12-08T10:00:00Z","dependency":{"state":"blocked","execution":{"job":"","attempt":0}}}`)
	}
	fan := func(class string) []string {
		return []string{
			stage("prodfan1", class, `,"fan_out":{"pieces":[{"key":"a"},{"key":"b"}],"max_concurrency":0},"outputs":{"o":"o"}},"state":"queued","queued":"2026-12-08T10:00:00Z","fan_out_children":["prodpc1a","prodpc1b"],"fan_out_next":2}`),
			stage("prodpc1a", class, `,"outputs":{"o":"o"}},"state":"succeeded","queued":"2026-12-08T10:00:00Z","attempt":1,"batch_parent":"prodfan1","piece":"a","output_refs":{"o":{"sha256":"`+missing("4")+`","size_bytes":2}},"finished_at":"2026-12-08T10:30:00Z"}`),
			stage("prodpc1b", class, `,"outputs":{"o":"o"}},"state":"queued","queued":"2026-12-08T10:00:00Z","batch_parent":"prodfan1","piece":"b"}`),
		}
	}
	// The round-7 review's dump shape: a ready after: edge whose producer
	// published its output to the NAS, so r6.77 bound it by path, not digest.
	// v7 cannot stage that input: a job that needs it, directly or through an
	// unfinished stage it waits on, is on a retired format.
	nasProducer := stage("nasprod1", "experiment", `,"outputs":{"clean.bin":"clean.bin"}},"state":"succeeded","queued":"2026-12-08T09:00:00Z","attempt":1,"finished_at":"2026-12-08T09:30:00Z"}`)
	nasBound := func(id, class, state, extra string) string {
		return stage(id, class, `,"after":{"job":"nasprod1","outputs":{"in.bin":"clean.bin"}}},"state":"`+state+`","queued":"2026-12-08T10:00:00Z"`+extra+`,"dependency":{"state":"ready","execution":{"id":"nasprod1","attempt":1},"inputs":{"in.bin":"results/nasprod1/clean.bin"}}}`)
	}
	pausedNAS := nasBound("prodnas1", "production", "paused", `,"pause":{"reason":"operator hold"},"pause_revision":1`)
	for _, c := range []struct {
		name, dump, files string
		sum               summary
		code              int
		says              string
	}{
		{"production running", running, files, ok, 3, "production prod0001 is running"},
		{"drain refused", base, files, refused, 3, "r6.77 refuses to drain host host-c"},
		{"environment unreadable", base, files, unreadable, 1, "prod0001: r6.77 could not read"},
		{"production missing input and checkpoint", strandedDump, bare, ok, 1, "unfinished production prodpaus needs"},
		{"production upstream missing an input", plus(upstream, after("prodaft1", "production", "upstrm01")), files, jobs(2), 1, "unfinished production prodaft1 needs"},
		{"production upstream's upstream missing an input", plus(upstream, after("upstrm02", "experiment", "upstrm01"), after("prodaft1", "production", "upstrm02")), files, jobs(3), 1, "unfinished production prodaft1 needs"},
		{"production upstream not in the dump", plus(after("prodaft1", "production", "gone0001")), files, jobs(1), 1, "unfinished production prodaft1 needs"},
		{"production fan-out piece output missing", plus(fan("production")...), files, jobs(3), 1, "unfinished production prodfan1 needs"},
		{"experiment upstream missing an input is reported", plus(upstream, after("expaft01", "experiment", "upstrm01")), files, jobs(2), 0, "expaft01 input via upstrm01"},
		{"experiment fan-out piece output missing is reported", plus(fan("experiment")...), files, jobs(3), 0, "needed by unfinished prodfan1 output via prodpc1a"},
		{"paused production stage bound to a NAS input", plus(nasProducer, pausedNAS), files, jobs(2), 3, "retired format prodnas1 (after: inputs in.bin bound to NAS paths): PRODUCTION"},
		{"production through a stage bound to a NAS input", plus(nasProducer, nasBound("expnas01", "experiment", "queued", ""), after("prodaft1", "production", "expnas01")), files, jobs(3), 3, "retired format prodaft1 (after: inputs in.bin bound to NAS paths through expnas01): PRODUCTION"},
		{"experiment stage bound to a NAS input is reported", plus(nasProducer, nasBound("expnas01", "experiment", "queued", "")), files, jobs(2), 0, "retired format expnas01 (after: inputs in.bin bound to NAS paths): restarts"},
		{"accepted", base, files, ok, 0, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			code, out, root := runImport(t, c.dump, c.files, c.sum)
			if code != c.code || !strings.Contains(out, c.says) {
				t.Fatalf("exit %d, want %d saying %q:\n%s", code, c.code, c.says, out)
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

// runImport runs the driver on a dump, its summary and an r6.77 store,
// returning the exit code, what it printed and the v7 root.
func runImport(t *testing.T, dump, files string, sum summary) (int, string, string) {
	t.Helper()
	dir := t.TempDir()
	dumpPath, sumPath, root := filepath.Join(dir, "dump.jsonl"), filepath.Join(dir, "summary.json"), filepath.Join(dir, "v7")
	os.WriteFile(dumpPath, []byte(dump), 0o600)
	sum677, _ := json.Marshal(sum)
	os.WriteFile(sumPath, sum677, 0o600)
	stdout := os.Stdout
	r, w, _ := os.Pipe()
	read := make(chan []byte)
	go func() { b, _ := io.ReadAll(r); read <- b }()
	os.Stdout = w
	code, err := run(dumpPath, sumPath, files, root, dir, time.Hour, false)
	w.Close()
	os.Stdout = stdout
	out := string(<-read)
	if err != nil {
		out += "error: " + err.Error() + "\n"
	}
	return code, out, root
}

// The seal needs an export that read r6.77's committed queue state: an
// empty backup (SQLite rejected it, or sqlite3 backed up a fresh database)
// exports as an empty queue, and an import of no job is accepted only when
// r6.77 itself held none.
func TestSealNeedsTheExportOfARealQueue(t *testing.T) {
	header := `{"kind":"header","release":"r6.77","snapshot_at":"2026-12-08T11:00:00Z","marker":"normalized-state-v3"}` + "\n"
	files := t.TempDir()
	os.MkdirAll(filepath.Join(files, "blobs"), 0o700)
	for _, c := range []struct {
		name string
		sum  summary
		code int
		says string
	}{
		{"empty backup", summary{}, 1, "no r6.77 queue state"},
		{"no job imported from a queue that held jobs", summary{StateMarker: r677StateMarker, Jobs: 4, Exported: map[string]int{}}, 1, "imported no job"},
		{"r6.77 was empty", summary{StateMarker: r677StateMarker, Exported: map[string]int{}}, 0, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			code, out, root := runImport(t, header, files, c.sum)
			if code != c.code || !strings.Contains(out, c.says) {
				t.Fatalf("exit %d, want %d saying %q:\n%s", code, c.code, c.says, out)
			}
			_, err := os.Stat(contract.ImportMarker(filepath.Join(root, "queue.db")))
			if sealed := err == nil; sealed != (c.code == 0) {
				t.Fatalf("sealed %v with exit %d", sealed, code)
			}
		})
	}
}
