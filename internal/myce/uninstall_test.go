package myce

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestUninstallResumesLocalCleanup(t *testing.T) {
	q, _ := fixture(t)
	server := httptest.NewServer(API{Queue: q, Token: "fixture-credential"}.Handler())
	t.Cleanup(server.Close)
	home := t.TempDir()
	c, err := PlanInstall("worker", home, "", home, server.URL, "uninstall-fixture", Detection{OS: "linux", Platform: "fake"})
	if err != nil {
		t.Fatal(err)
	}
	c.HostID, c.Heartbeat = c.Name, time.Millisecond
	if err := PrepareStateRoots(c.State); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(c.Service), 0700); err != nil {
		t.Fatal(err)
	}
	for path, data := range map[string]string{
		c.Service:     "[Service]\n",
		c.Config:      "{}",
		c.Credentials: "MYCE_TOKEN=fixture-credential\nMYCE_QUEUE=" + server.URL + "\n",
	} {
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	m := machine(c.Name, "fake", c.HostID)
	check(t, q, m, nil)
	if err := saveWorkerJSON(c.State, "state.json", workerState{Session: m.Session}); err != nil {
		t.Fatal(err)
	}
	if err := q.Leave(m.ID, false); err != nil {
		t.Fatal(err)
	}
	check(t, q, m, nil)
	errReload := errors.New("service manager reload failed")
	reloads, stops := 0, 0
	manager := func(_ context.Context, _ string, args ...string) ([]byte, error) {
		switch {
		case slices.Contains(args, "disable"):
			stops++
		case slices.Contains(args, "daemon-reload"):
			reloads++
			if reloads == 1 {
				return nil, errReload
			}
		}
		return nil, nil
	}
	if err := Uninstall(t.Context(), c, false, false, manager); !errors.Is(err, errReload) {
		t.Fatalf("expected cleanup failure after queue retirement, got %v", err)
	}
	if _, err := os.Stat(c.Config); err != nil {
		t.Fatal("cleanup failure lost its retry config", err)
	}
	if _, err := os.Stat(c.Credentials); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("cleanup failure retained the credential", err)
	}
	if err := Uninstall(t.Context(), c, false, false, manager); err != nil {
		t.Fatal("retry required the removed credential", err)
	}
	if stops != 1 || reloads != 2 {
		t.Fatalf("unexpected service operations on retry: stops=%d reloads=%d", stops, reloads)
	}
}
