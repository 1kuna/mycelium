package submission

import (
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
)

// Converting an adapter that sits inside its own source directory, in place,
// keeps its default key, so resubmitting finds the same job (#2657 review).
func TestConvertInputsInPlaceKeepsDefaultKeyAndJob(t *testing.T) {
	root := submissionFixtureRoot(t)
	t.Chdir(root)
	state := t.TempDir()
	if err := os.Chmod(state, 0700); err != nil {
		t.Fatal(err)
	}
	q, err := myce.Open(filepath.Join(state, "queue.db"), filepath.Join(state, "checkpoints"), myce.RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.ConfigureFileStore(filepath.Join(state, "files"), 1<<20, true); err != nil {
		t.Fatal(err)
	}
	if _, err := q.CheckinKeyed(myce.Checkin{AttemptProtocol: "keyed-attempt-v1", Machine: myce.Machine{
		ID: "worker", Session: "session", GPU: "cpu", CPUIsolation: "select-none",
		HostMemoryMeasured: true, HostAvailableMemoryGB: 8,
		CapabilityProfile: &myce.CapabilityProfile{OS: runtime.GOOS, Arch: runtime.GOARCH, MemoryLayout: "separate", LogicalCPUs: 4, SystemMemoryBytes: 8 << 30},
	}}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(myce.API{Queue: q, Token: "fixture"}.Handler())
	defer server.Close()
	stored := filepath.Join(state, "stored")
	if err := os.WriteFile(stored, []byte("preexisting"), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := (&myce.Client{URL: server.URL, Token: "fixture"}).UploadLocalFile(t.Context(), stored)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir("source", 0700); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{"source/command.sh": "true\n", "local.dat": "local bytes"} {
		if err := os.WriteFile(name, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	adapter := "source/adapter.yaml"
	if err := os.WriteFile(adapter, []byte(fmt.Sprintf(`project: adapter-fixture
entries:
  asr:
    class: production
    source: {directory: source}
    run: {command: [sh, command.sh]}
    targets: [{os: %s, arch: %s, platform: cpu}]
    shared_inputs: # read in place
      stored: {sha256: %s, size_bytes: %d}
      data: {local: local.dat}
`, runtime.GOOS, runtime.GOARCH, ref.SHA256, ref.SizeBytes)), 0600); err != nil {
		t.Fatal(err)
	}
	options := Options{Address: server.URL, Token: "fixture"}
	before, err := RunSource(t.Context(), adapter, "asr", options, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := authoring.ConvertInputs(adapter)
	if err != nil {
		t.Fatal(err)
	}
	backup, err := plan.ApplyInPlace(adapter)
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(backup)
	if rel, err := filepath.Rel(root, backup); err == nil && !strings.HasPrefix(rel, "..") {
		t.Fatalf("backup %s is inside the project", backup)
	}
	if written, _ := os.ReadFile(adapter); strings.Contains(string(written), "shared_inputs") {
		t.Fatalf("not converted:\n%s", written)
	}
	after, err := RunSource(t.Context(), adapter, "asr", options, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if before.Key != after.Key || before.JobID != after.JobID {
		t.Fatalf("conversion split the job: key %s -> %s, job %s -> %s", before.Key, after.Key, before.JobID, after.JobID)
	}
}
