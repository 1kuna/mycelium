package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestUsageCommandCallsAuthenticatedAPI(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/usage" || r.URL.Query().Get("since") != "168h0m0s" || r.Header.Get("Authorization") != "Bearer test-only" {
			t.Errorf("bad usage request %s %s", r.URL, r.Header.Get("Authorization"))
		}
		fmt.Fprint(w, `{"machines":[],"projects":[]}`)
	}))
	defer s.Close()
	saved := os.Stdout
	f, e := os.CreateTemp(t.TempDir(), "usage-output")
	if e != nil {
		t.Fatal(e)
	}
	os.Stdout = f
	defer func() { os.Stdout = saved; f.Close() }()
	if e = run([]string{"usage", "--queue", s.URL, "--token", "test-only", "--since", "7d", "--by", "machine"}); e != nil {
		t.Fatal(e)
	}
	data, e := os.ReadFile(f.Name())
	if e != nil || !strings.Contains(string(data), "No observed usage yet.") {
		t.Fatal(string(data), e)
	}
}
