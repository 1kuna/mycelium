package myce

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestClientResultFilesStayUnderSelectedRoot(t *testing.T) {
	const name = "nested/out.txt"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/jobs/job/recovery-plan":
			json.NewEncoder(w).Encode(RecoveryPlan{Execution: Execution{ID: "job", Attempt: 1}, Machine: "worker", Session: "session", Outputs: []string{name}})
		case "/api/jobs/job":
			json.NewEncoder(w).Encode(Job{ID: "job", State: "succeeded", OutputRefs: FileManifest{name: {SHA256: strings.Repeat("a", 64), SizeBytes: 1}}})
		default:
			t.Errorf("result path escaping root reached transfer: %s", r.URL.Path)
			http.Error(w, "unexpected transfer", http.StatusBadRequest)
		}
	}))
	defer server.Close()
	client := Client{URL: server.URL, Token: "fixture"}
	root, outside := t.TempDir(), t.TempDir()
	if err := os.Symlink(outside, filepath.Join(root, "nested")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "out.txt"), []byte("outside source root"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := client.RecoverLocalResult(t.Context(), "job", LocalRecovery{Root: root, Key: "containment", RequestedBy: "owner", Reason: "retained bytes", Source: RecoverySource{Kind: "upload", Location: "fixture"}}); err == nil {
		t.Fatal("recovery escaped the selected source root")
	}
	if err := client.FetchJobResult(t.Context(), "job", root, 0, "", nil); err == nil || !strings.Contains(err.Error(), "directory") {
		t.Fatalf("download used a symlinked parent: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(outside, "out.txt")); err != nil || string(got) != "outside source root" {
		t.Fatalf("download changed bytes outside the chosen destination: %q (%v)", got, err)
	}
}
