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
	path := filepath.Join(t.TempDir(), "release.json")
	if err := os.WriteFile(path, envelope, 0600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got struct {
			Operation     string `json:"operation"`
			SignedRelease []byte `json:"signed_release"`
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/fleet/upgrade/close" || json.NewDecoder(r.Body).Decode(&got) != nil ||
			got.Operation != operation || string(got.SignedRelease) != string(envelope) {
			t.Error("close did not send the operation ID and signed release")
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(myce.FleetUpgradeStatus{Operation: operation, State: "closed"})
	}))
	defer server.Close()
	t.Setenv("MYCE_QUEUE", server.URL)
	t.Setenv("MYCE_TOKEN", "test-only")
	out, _, err := captureUsageOutput(t, []string{"fleet", "close", "--release-manifest", path, operation})
	var status myce.FleetUpgradeStatus
	if err != nil || json.Unmarshal([]byte(out), &status) != nil || status.Operation != operation || status.State != "closed" {
		t.Fatalf("close lost the operation receipt: %v", err)
	}
}
