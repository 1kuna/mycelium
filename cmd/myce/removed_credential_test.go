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
	requireNoError(t, err)
	defer q.Close()
	server := httptest.NewServer((myce.API{Queue: q, Token: token}).Handler())
	defer server.Close()
	t.Setenv("MYCE_QUEUE", server.URL)
	t.Setenv("MYCE_TOKEN", token)
	t.Setenv("MYCE_JOINING_FILE", "")
	_, _, err = captureUsageOutput(t, []string{"policy", "get"})
	if err != nil {
		t.Fatalf("CLI refused the configured fleet token: %v", err)
	}
}
