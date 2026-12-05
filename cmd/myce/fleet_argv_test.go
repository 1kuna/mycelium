package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"mycelium/internal/myce"
)

func TestFleetUpgradeRunbookArgv(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want myce.FleetUpgradeRequest
	}{
		{nil, myce.FleetUpgradeRequest{Urgency: "normal"}},
		{[]string{"--release", "fixture-release"}, myce.FleetUpgradeRequest{Release: "fixture-release", Urgency: "normal"}},
		{[]string{"--host", "fixture-host"}, myce.FleetUpgradeRequest{Host: "fixture-host", Urgency: "normal"}},
		{[]string{"--urgency", "critical"}, myce.FleetUpgradeRequest{Urgency: "critical"}},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var got myce.FleetUpgradeRequest
			if r.Method != http.MethodPost || r.URL.Path != "/api/fleet/upgrade" ||
				json.NewDecoder(r.Body).Decode(&got) != nil ||
				got.Release != tc.want.Release || got.Host != tc.want.Host || got.Urgency != tc.want.Urgency {
				t.Error("upgrade did not send the expected request")
				http.Error(w, "unexpected request", http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(myce.FleetUpgradeStatus{Operation: "fixture-operation", Urgency: got.Urgency})
		}))
		t.Cleanup(server.Close)
		t.Setenv("MYCE_QUEUE", server.URL)
		t.Setenv("MYCE_TOKEN", "test-only")
		args := append([]string{"fleet", "upgrade"}, tc.args...)
		out, _, err := captureUsageOutput(t, args)
		var status myce.FleetUpgradeStatus
		if err != nil || json.Unmarshal([]byte(out), &status) != nil ||
			status.Operation != "fixture-operation" || status.Urgency != tc.want.Urgency {
			t.Fatalf("upgrade %v lost the operation receipt: %v", tc.args, err)
		}
	}
}

func TestFleetCloseRunbookArgv(t *testing.T) {
	const operation = "fixture-operation"
	envelope := []byte(`{"manifest":{},"signature":"fixture"}`)
	dir := t.TempDir()
	state := filepath.Join(dir, "state")
	if err := os.Mkdir(state, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "release.json")
	if err := os.WriteFile(path, envelope, 0600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got struct {
			Operation     string `json:"operation"`
			SignedRelease []byte `json:"signed_release"`
			Worker        struct {
				Host, Machine string
				PID           int
				Slot          myce.ReleaseSlotIdentity
			} `json:"worker"`
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/fleet/upgrade/close" || json.NewDecoder(r.Body).Decode(&got) != nil ||
			got.Operation != operation || string(got.SignedRelease) != string(envelope) ||
			got.Worker.Host != "fixture-host" || got.Worker.Machine != "fixture-worker" || got.Worker.PID != 123 || got.Worker.Slot.Size != 9 {
			t.Error("close did not send the operation ID, signed release and local worker observation")
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(myce.FleetUpgradeStatus{Operation: operation, State: "closed"})
	}))
	defer server.Close()
	c := myce.ServiceConfig{Role: "worker", HostID: "fixture-host", Name: "fixture-worker", Queue: server.URL, State: state,
		Config: filepath.Join(dir, "config.json"), Binary: filepath.Join(dir, "myce"), Service: filepath.Join(dir, "myce-worker.service"),
		Credentials: filepath.Join(dir, "credentials"), Detection: myce.Detection{OS: "linux", Arch: "amd64"}}
	config, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	for filename, data := range map[string][]byte{
		c.Config: config, c.Binary: []byte("incumbent"), c.Service: []byte("fixture"),
		c.Credentials: []byte("MYCE_TOKEN=test-only\nMYCE_QUEUE=" + server.URL + "\n"),
	} {
		if err := os.WriteFile(filename, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	manager := `#!/bin/sh
case "$2" in
  list-jobs) exit 0 ;;
  show) printf 'ActiveState=active\nSubState=running\nMainPID=123\nNRestarts=0\nResult=success\n' ;;
  *) exit 1 ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "systemctl"), []byte(manager), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	out, _, err := captureUsageOutput(t, []string{"fleet", "close", "--config", c.Config, "--release-manifest", path, operation})
	var status myce.FleetUpgradeStatus
	if err != nil || json.Unmarshal([]byte(out), &status) != nil || status.Operation != operation || status.State != "closed" {
		t.Fatalf("close lost the operation receipt: %v", err)
	}
}
