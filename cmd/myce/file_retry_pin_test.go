package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/internal/myce"
)

func TestFilePinCommand(t *testing.T) {
	ctx := context.Background()
	deadline := time.Date(2026, time.November, 30, 0, 0, 0, 0, time.UTC)
	want := myce.FileRetryPinRequest{Project: "example", Key: "retry", ExpiresAt: deadline,
		Sources: map[string][]myce.FileRef{"source": {{SHA256: "sample", SizeBytes: 8}}}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("missing installed authority")
		}
		switch r.Method {
		case http.MethodPost:
			var req myce.FileRetryPinRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || r.URL.Path != "/api/files/pins" ||
				req.Project != want.Project || req.Key != want.Key || !req.ExpiresAt.Equal(want.ExpiresAt) || len(req.Sources["source"]) != 1 {
				t.Errorf("unexpected pin request: %+v %v", req, err)
			}
		case http.MethodGet, http.MethodDelete:
			if r.URL.Path != "/api/files/pins/receipt" || r.URL.Query().Get("project") != want.Project {
				t.Errorf("unexpected pin lookup: %s", r.URL)
			}
		default:
			t.Errorf("unexpected method %s", r.Method)
		}
		json.NewEncoder(w).Encode(myce.FileRetryPinStatus{ID: "receipt", Project: want.Project, ExpiresAt: deadline})
	}))
	defer server.Close()
	t.Setenv("MYCE_TOKEN", "fixture")
	data, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "pin.json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"create", "--queue", server.URL, path},
		{"status", "--queue", server.URL, "--project", want.Project, "receipt"},
		{"release", "--queue", server.URL, "--project", want.Project, "receipt"},
	} {
		var out bytes.Buffer
		if err := filePinCommand(ctx, args, &out); err != nil {
			t.Fatal(err)
		}
		var receipt myce.FileRetryPinStatus
		if err := json.Unmarshal(out.Bytes(), &receipt); err != nil || receipt.ID != "receipt" {
			t.Fatalf("pin command reply = %+v, %v", receipt, err)
		}
	}
}
