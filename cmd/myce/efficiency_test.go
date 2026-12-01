package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/internal/myce"
)

func TestEfficiencyCommand(t *testing.T) {
	idle, busy := 2.0, .6
	report := &myce.EfficiencyReport{
		Metrics:      &myce.EfficiencyMetrics{IdleCompatibleGPUHours: &idle, UnjustifiedHostPins: 1, NonProductionGPUBusyShare: &busy},
		Stranded:     []myce.StrandedDemand{{JobID: "waiting", Host: "peer", Fields: []string{"targets"}}},
		Restrictions: []myce.ProjectRestrictions{{Project: "demo", UnjustifiedHostPins: 1, HostRestricted: 1, HostWaitSeconds: 3600, HostStrandedJobs: 1, Restricted: 1, RestrictedWaitSeconds: 7200, StrandedJobs: 1}, {Project: "other"}},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/efficiency" {
			t.Errorf("broad read: %s", r.URL.Path)
		}
		_ = json.NewEncoder(w).Encode(report)
	}))
	defer server.Close()
	t.Setenv("HOME", t.TempDir())
	for _, asJSON := range []bool{false, true} {
		args := []string{"efficiency", "--queue", server.URL, "--token", "test"}
		if asJSON {
			args = append(args, "--json")
		}
		out, _, err := captureUsageOutput(t, args)
		if err != nil {
			t.Fatal(err)
		}
		if asJSON {
			var got myce.EfficiencyReport
			if err := json.Unmarshal([]byte(out), &got); err != nil || len(got.Stranded) != 1 || got.Restrictions[0].Restricted != 1 || got.Restrictions[0].RestrictedWaitSeconds != 7200 || got.Restrictions[0].StrandedJobs != 1 || got.Restrictions[0].HostWaitSeconds != 3600 || got.Restrictions[0].HostStrandedJobs != 1 {
				t.Fatal(out, err)
			}
		} else if strings.Count(out, "\n") != 3 || !strings.Contains(out, "2.0 idle GPU-hours while compatible work waited") ||
			!strings.Contains(out, "1 jobs naming a machine without a qualifying placement reason") ||
			!strings.Contains(out, "60.0% GPU busy share outside production activity") {
			t.Fatal(out)
		}
	}
	out, _, err := captureUsageOutput(t, []string{"efficiency", "--queue", server.URL, "--token", "test", "--project", "demo"})
	if err != nil || strings.Count(out, "\n") != 3 || !strings.Contains(out, "1 jobs naming a machine without a qualifying placement reason") ||
		strings.Contains(out, "peer") || strings.Contains(out, "other") {
		t.Fatal(out, err)
	}
}

// Consumers never export MYCE_TOKEN (the skill forbids it); efficiency and
// usage resolve the installed worker authority like status does.
func TestEfficiencyAndUsageUseInstalledAuthority(t *testing.T) {
	const token = "installed-fixture-token"
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/efficiency":
			_ = json.NewEncoder(w).Encode(&myce.EfficiencyReport{CPUStatus: "unknown"})
		case "/api/usage":
			_ = json.NewEncoder(w).Encode(myce.UsageReport{})
		default:
			t.Errorf("unexpected read: %s", r.URL.Path)
		}
	}))
	defer server.Close()
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, name := range []string{"MYCE_TOKEN", "MYCE_QUEUE", "MYCE_JOINING_FILE"} {
		t.Setenv(name, "")
	}
	joining := filepath.Join(home, "joining.json")
	hash := sha256.Sum256(server.Certificate().Raw)
	if err := myce.WriteInvitation(joining, myce.Invitation{Version: 1, Token: token, Address: server.URL, Fingerprint: hex.EncodeToString(hash[:])}); err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(home, ".local", "share", "mycelium", "worker", "config.json")
	if err := os.MkdirAll(filepath.Dir(config), 0700); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(myce.ServiceConfig{Role: "worker", JoiningFile: joining})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(config, data, 0600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"efficiency"}, {"usage"}} {
		out, stderr, err := captureUsageOutput(t, args)
		if err != nil || strings.Contains(out+stderr, token) {
			t.Fatalf("%v: %v %s %s", args, err, out, stderr)
		}
	}
}
