package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"mycelium/internal/installation"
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
		shadow, err := installation.ParseFleetUpgrade(tc.args, io.Discard)
		if err != nil || shadow.Host != tc.want.Host || shadow.Release != tc.want.Release || shadow.Urgency != tc.want.Urgency {
			t.Fatal("replacement parser changed the fleet upgrade request", err)
		}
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
