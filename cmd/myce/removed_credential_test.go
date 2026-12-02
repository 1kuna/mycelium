package main

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"mycelium/internal/myce"
)

func TestForegroundLeaveRefusesConfiguredProjectFile(t *testing.T) {
	const fleet = "synthetic-fleet"
	projectFile := filepath.Join(t.TempDir(), "project.credential")
	if err := os.WriteFile(projectFile, []byte("myce_project_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var authenticatedLeave atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && r.URL.Path == "/api/workers/fixture/leave" && r.Header.Get("Authorization") == "Bearer "+fleet {
			authenticatedLeave.Store(true)
			fmt.Fprint(w, `{"ok":true,"waiting_for_non_resumable":false}`)
			return
		}
		http.Error(w, "unexpected request", http.StatusBadRequest)
	}))
	defer server.Close()
	t.Setenv("MYCE_TOKEN", fleet)
	t.Setenv("MYCE_QUEUE", server.URL)
	t.Setenv("MYCE_PROJECT_TOKEN_FILE", projectFile)
	t.Setenv("MYCE_JOINING_FILE", "")
	_, _, err := captureUsageOutput(t, []string{"leave", "--name", "fixture", "--now"})
	var typed *myce.HTTPError
	if authenticatedLeave.Load() {
		t.Fatalf("leave sent the ambient fleet token despite the configured project file, returned %v", err)
	}
	if !errors.As(err, &typed) || typed.Code != "scoped_credential_removed" {
		t.Fatalf("want scoped_credential_removed, got %v", err)
	}
}
func TestOwnerCommandRefusesConfiguredProjectFile(t *testing.T) {
	t.Setenv("MYCE_PROJECT_TOKEN_FILE", "/unused/synthetic-project.credential")
	_, _, err := captureUsageOutput(t, []string{"policy", "set", "fixture.yaml", "--if-revision", "1"})
	var typed *myce.HTTPError
	if !errors.As(err, &typed) || typed.Code != "scoped_credential_removed" {
		t.Fatalf("want scoped_credential_removed, got %v", err)
	}
}

func TestFleetCredentialWithProjectShapeReachesQueue(t *testing.T) {
	t.Setenv("MYCE_PROJECT_TOKEN_FILE", "")
	t.Setenv("MYCE_DEV_SESSION_ROOT", "")
	token := "myce_project_" + strings.Repeat("A", 43)
	q, err := myce.Open(t.TempDir()+"/queue.db", t.TempDir(), myce.RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	server := httptest.NewServer((myce.API{Queue: q, Token: token}).Handler())
	defer server.Close()
	raw := myce.Client{URL: server.URL, Token: token}
	if err := raw.Call(t.Context(), http.MethodGet, "/api/policy", nil, nil); err != nil {
		t.Fatalf("the queue didn't accept its own configured credential: %v", err)
	}
	t.Setenv("MYCE_QUEUE", server.URL)
	t.Setenv("MYCE_TOKEN", token)
	t.Setenv("MYCE_JOINING_FILE", "")
	_, _, err = captureUsageOutput(t, []string{"policy", "get"})
	if err != nil {
		t.Fatalf("raw client HTTP request passed; CLI refused the same configured fleet token: %v", err)
	}
}
