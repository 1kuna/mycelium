package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"mycelium/internal/myce"
)

func TestFleetCredentialWithProjectShapeReachesQueue(t *testing.T) {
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
