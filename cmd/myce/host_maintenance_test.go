package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"mycelium/internal/cli"
	"mycelium/internal/myce"
)

func hostMaintenanceCommand(ctx context.Context, args []string, out io.Writer) error {
	_, err := queueCLI(out, io.Discard, false).Dispatch(ctx, "host", args)
	return err
}

func waitHostCLI(ctx context.Context, c myce.Client, host string, timeout time.Duration, clock myce.Clock, pause func(context.Context, time.Duration) error) (myce.HostMaintenanceStatus, error) {
	c.Clock, c.Pause = clock, pause
	var out bytes.Buffer
	command := cli.CLI{Out: &out, Err: io.Discard, Open: func(cli.Authority) (cli.Connection, error) {
		return cli.Connection{Client: c.WithoutRetries()}, nil
	}}
	_, err := command.Dispatch(ctx, "host", []string{"status", host, "--wait", "--timeout", timeout.String()})
	var status myce.HostMaintenanceStatus
	if out.Len() > 0 {
		err = errors.Join(err, json.Unmarshal(out.Bytes(), &status))
	}
	return status, err
}

func maintenanceCLIWorker(id string) myce.Machine {
	return myce.Machine{Capabilities: []string{"native_isolation_landlock"}, ID: id, HostID: "host", Device: id, Session: "session-" + id, GPU: "fake", FreeMemoryGB: 8, HostMemoryMeasured: true, HostAvailableMemoryGB: 16, CapabilityProfile: &myce.CapabilityProfile{Version: 0, OS: "linux", Arch: "amd64", LogicalCPUs: 64, MemoryLayout: "separate", SystemMemoryBytes: 32 << 30}}
}

func TestHostMaintenancePlacementCLI(t *testing.T) {
	q, clock, _, _ := waitQueue(t)
	if _, err := currentCLICheckin(q, clock, myce.Checkin{Machine: maintenanceCLIWorker("worker")}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer((myce.API{Queue: q, Token: "test-only"}).Handler())
	defer server.Close()
	t.Setenv("MYCE_TOKEN", "test-only")
	for _, enabled := range []bool{true, false} {
		var out bytes.Buffer
		flag := "--last-resort=false"
		if enabled {
			flag = "--last-resort=true"
		}
		if err := hostMaintenanceCommand(context.Background(), []string{"placement", "host", flag, "--queue", server.URL}, &out); err != nil {
			t.Fatal(err)
		}
		var status myce.HostMaintenanceStatus
		if err := json.Unmarshal(out.Bytes(), &status); err != nil || status.Policy.LastResort != enabled || status.Policy.Mode != "enabled" {
			t.Fatal("placement did not edit enabled host", out.String(), err)
		}
		if err := hostMaintenanceCommand(context.Background(), []string{"status", "host", "--queue", server.URL}, &bytes.Buffer{}); err != nil {
			t.Fatal(err)
		}
		clock.advance(time.Second) // Global status may lag by one cache lifetime.
		output, _, err := captureUsageOutput(t, []string{"status", "--history", "--queue", server.URL, "--token", "test-only"})
		if err != nil || strings.Contains(output, `"last_resort": true`) != enabled {
			t.Fatal("CLI status hid placement policy", output, err)
		}
	}
	for _, args := range [][]string{{"placement", "host"}, {"placement", "host", "--last-resort", "--wait"}, {"status", "host", "--last-resort"}, {"resume", "host", "--last-resort=false"}} {
		if err := hostMaintenanceCommand(context.Background(), args, &bytes.Buffer{}); err == nil {
			t.Fatal("accepted invalid placement arguments", args)
		}
	}
	// MY-45: the role is an explicit host property, editable while enabled.
	var out bytes.Buffer
	if err := hostMaintenanceCommand(context.Background(), []string{"role", "host", "--role", "services", "--queue", server.URL}, &out); err != nil {
		t.Fatal(err)
	}
	var status myce.HostMaintenanceStatus
	if err := json.Unmarshal(out.Bytes(), &status); err != nil || status.Policy.Role != "services" || status.Policy.Mode != "enabled" {
		t.Fatal("role did not edit enabled host", out.String(), err)
	}
	for _, args := range [][]string{{"role", "host"}, {"role", "host", "--role", "gpu", "--queue", server.URL}, {"placement", "host", "--last-resort", "--role", "node"}} {
		if err := hostMaintenanceCommand(context.Background(), args, &bytes.Buffer{}); err == nil {
			t.Fatal("accepted invalid role arguments", args)
		}
	}
}
func TestHostMaintenanceCLIAndWaitCustody(t *testing.T) {
	q, clock, _, _ := waitQueue(t)
	a, b := maintenanceCLIWorker("gpu0"), maintenanceCLIWorker("gpu1")
	submitted := waitSubmit(t, q)
	reply, err := currentCLICheckin(q, clock, myce.Checkin{Machine: a})
	if err != nil || reply.Job == nil {
		t.Fatal(reply, err)
	}
	execution := myce.Result{Machine: a.ID, Session: a.Session, Execution: myce.Execution{ID: submitted.ID, Attempt: reply.Job.Attempt}}
	if err = q.Started(execution); err != nil {
		t.Fatal(err)
	}
	if _, err = currentCLICheckin(q, clock, myce.Checkin{Machine: b}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer((myce.API{Queue: q, Token: "test-only"}).Handler())
	defer server.Close()
	t.Setenv("MYCE_TOKEN", "test-only")
	var out bytes.Buffer
	expected := clock.Now().Add(time.Hour).UTC()
	if err = hostMaintenanceCommand(context.Background(), []string{"drain", "host", "--queue", server.URL,
		"--reason", "scheduled service", "--expected-return", expected.Format(time.RFC3339Nano)}, &out); err != nil {
		t.Fatal(err)
	}
	var status myce.HostMaintenanceStatus
	if err = json.Unmarshal(out.Bytes(), &status); err != nil || status.Policy.Mode != "drained" || len(status.Attempts) != 1 {
		t.Fatal(out.String(), err)
	}
	if status.Policy.Reason != "scheduled service" || !status.Policy.ExpectedReturn.Equal(expected) {
		t.Fatal("missing maintenance metadata", status.Policy)
	}
	client := myce.Client{URL: server.URL, Token: "test-only"}
	status, err = waitHostCLI(context.Background(), client, "host", 6*time.Second, clock, func(_ context.Context, d time.Duration) error { clock.advance(d); return nil })
	if err == nil || !strings.Contains(err.Error(), "timed out") || len(status.Attempts) != 1 || status.Quiescent {
		t.Fatal(status, err)
	}
	current, err := q.HostMaintenanceStatus("host")
	if err != nil || len(current.Attempts) != 1 || len(current.PendingReleases) != 1 {
		t.Fatal("wait changed custody", current, err)
	}
	execution.Success = true
	if err = q.Complete(execution); err != nil {
		t.Fatal(err)
	}
	for _, m := range []myce.Machine{a, b} {
		if _, err = currentCLICheckin(q, clock, myce.Checkin{Machine: m}); err != nil {
			t.Fatal(err)
		}
	}
	status, err = waitHostCLI(context.Background(), client, "host", time.Second, clock, func(context.Context, time.Duration) error { t.Fatal("quiescent host waited"); return nil })
	if err != nil || !status.Quiescent {
		t.Fatal(status, err)
	}
	out.Reset()
	if err = hostMaintenanceCommand(context.Background(), []string{"budget", "--queue", server.URL, "host", "--memory-budget-gb", "4", "--cpu-budget-cores", "3"}, &out); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(out.Bytes(), &status); err != nil || status.Policy.MemoryBudget.Bytes != 4<<30 || status.Policy.CPUBudgetCores == nil || *status.Policy.CPUBudgetCores != 3 {
		t.Fatal(out.String(), err)
	}
	for _, args := range [][]string{{"status", "host", "--stop"}, {"resume", "host", "--wait"}, {"status", "host", "--memory-budget-gb", "4"}, {"disable", "host", "--timeout", "0s"}, {"budget", "host"}, {"status", "host", "--cpu-budget-cores", "3"}} {
		if err = hostMaintenanceCommand(context.Background(), args, &bytes.Buffer{}); err == nil {
			t.Fatal("accepted invalid args", args)
		}
	}
	out.Reset()
	if err = hostMaintenanceCommand(context.Background(), []string{"status", "unknown", "--queue", server.URL}, &out); err == nil || !strings.Contains(out.String(), `"healthy":false`) {
		t.Fatal("unknown worker health passed", out.String(), err)
	}
	server.Close()
	if _, err = waitHostCLI(context.Background(), client, "host", time.Second, clock, func(context.Context, time.Duration) error { t.Fatal("queue outage was ignored"); return nil }); err == nil {
		t.Fatal("queue outage passed wait")
	}
}

// #215: an enrolled operator machine manages hosts through installed, pinned
// authority with no MYCE_TOKEN, like status and cancel (#207).
func TestHostMaintenanceInstalledAuthority(t *testing.T) {
	q, _, _, _ := waitQueue(t)
	m := maintenanceCLIWorker("worker")
	m.Devices = []myce.MachineDevice{{ID: "0", Platform: "fake", Identity: "fake-stable", Selector: "0", MemoryMode: "fixed", TotalMemoryGB: 8, BudgetGB: 8, FreeMemoryGB: 8}}
	if _, err := fixtureQueueCheckin(q, myce.Checkin{Machine: m}); err != nil {
		t.Fatal(err)
	}
	const token = "host-fixture-token"
	server := httptest.NewTLSServer(myce.API{Queue: q, Token: token}.Handler())
	defer server.Close()
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, name := range []string{"MYCE_TOKEN", "MYCE_QUEUE", "MYCE_JOINING_FILE"} {
		t.Setenv(name, "")
	}
	joining := filepath.Join(home, "joining.json")
	hash := sha256.Sum256(server.Certificate().Raw)
	invitation := myce.Invitation{Version: 1, Token: token, Address: server.URL, Fingerprint: hex.EncodeToString(hash[:])}
	if err := myce.WriteInvitation(joining, invitation); err != nil {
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
	for _, tc := range []struct {
		args []string
		ok   func(myce.HostMaintenanceStatus) bool
	}{
		{[]string{"device", "disable", "host", "0", "--reason", "driver faults"}, func(s myce.HostMaintenanceStatus) bool {
			return len(s.DeviceMaintenance) == 1 && s.DeviceMaintenance[0].Disabled
		}},
		{[]string{"device", "enable", "host", "fake-stable"}, func(s myce.HostMaintenanceStatus) bool {
			return len(s.DeviceMaintenance) == 1 && !s.DeviceMaintenance[0].Disabled
		}},
		{[]string{"drain", "host"}, func(s myce.HostMaintenanceStatus) bool { return s.Policy.Mode == "drained" }},
		{[]string{"budget", "host", "--memory-budget-gb", "4"}, func(s myce.HostMaintenanceStatus) bool {
			return s.Policy.MemoryBudget != nil && s.Policy.MemoryBudget.Bytes == 4<<30 && s.Policy.MemoryBudget.ManualOverride
		}},
		{[]string{"rebase-memory", "host"}, func(s myce.HostMaintenanceStatus) bool {
			return s.Policy.Mode == "drained" && s.ExternalMemory != nil && !s.ExternalMemory.RebaseRequestedAt.IsZero()
		}},
		{[]string{"placement", "host", "--last-resort=true"}, func(s myce.HostMaintenanceStatus) bool { return s.Policy.LastResort }},
		{[]string{"resume", "host"}, func(s myce.HostMaintenanceStatus) bool {
			return s.Policy.Mode == "enabled" && s.ExternalMemory != nil && s.ExternalMemory.RebaseRequestedAt.IsZero()
		}},
	} {
		var out bytes.Buffer
		var status myce.HostMaintenanceStatus
		if err = hostMaintenanceCommand(context.Background(), tc.args, &out); err != nil || json.Unmarshal(out.Bytes(), &status) != nil || !tc.ok(status) {
			t.Fatalf("host %v: %s %v", tc.args, out.String(), err)
		}
		if strings.Contains(out.String(), token) {
			t.Fatal("host maintenance exposed authority")
		}
	}
	// A wrong installed pin must refuse before the policy changes.
	invitation.Fingerprint = strings.Repeat("0", 64)
	if err = myce.WriteInvitation(joining, invitation); err != nil {
		t.Fatal(err)
	}
	if err = hostMaintenanceCommand(context.Background(), []string{"device", "disable", "host", "0", "--config", config}, &bytes.Buffer{}); err == nil {
		t.Fatal("host maintenance accepted a mismatched certificate pin")
	}
	if current, err := q.HostMaintenanceStatus("host"); err != nil || current.Policy.Mode != "enabled" {
		t.Fatalf("pin refusal changed policy: %+v %v", current.Policy, err)
	}
}

func TestHostMaintenanceBudgetDryRun(t *testing.T) {
	for _, tc := range []struct {
		role string
		room float64
	}{
		{role: "node", room: 18},
		{role: "services", room: 18},
	} {
		t.Run(tc.role, func(t *testing.T) {
			q, clock, _, _ := waitQueue(t)
			m := maintenanceCLIWorker("worker")
			m.MemoryObservation = &myce.HostMemoryObservation{
				TotalGB: 32, UsedGB: 4, MyceliumGB: 2, ReserveGB: 6,
				BaselineVersion: 1, Quiescent: true,
			}
			checkin := func() myce.Reply {
				m.HostMemoryMeasured, m.HostAvailableMemoryGB = true, 32-m.MemoryObservation.UsedGB-6
				t.Helper()
				reply, err := currentCLICheckin(q, clock, myce.Checkin{Machine: m})
				if err != nil {
					t.Fatal(err)
				}
				clock.advance(time.Second)
				return reply
			}
			for range 10 {
				checkin()
			}
			m.MemoryObservation.UsedGB = 8
			checkin()

			server := httptest.NewServer((myce.API{Queue: q, Token: "test-only"}).Handler())
			defer server.Close()
			t.Setenv("MYCE_TOKEN", "test-only")
			run := func(args ...string) *bytes.Buffer {
				t.Helper()
				out := new(bytes.Buffer)
				if err := hostMaintenanceCommand(t.Context(), append(args, "--queue", server.URL), out); err != nil {
					t.Fatal(err)
				}
				return out
			}
			if tc.role == "services" {
				run("role", "host", "--role", tc.role)
			}
			before, err := q.HostMaintenanceStatus("host")
			if err != nil {
				t.Fatal(err)
			}
			if before.ExternalMemory == nil || before.ExternalMemory.Week.MaxGB != 6 {
				t.Fatal("host status missing legacy history", before.ExternalMemory)
			}
			out := run("budget", "host", "--dry-run")
			var preview myce.HostBudgetSuggestion
			if err := json.Unmarshal(out.Bytes(), &preview); err != nil {
				t.Fatal(out.String(), err)
			}
			if !preview.DryRun || preview.SuggestedGB != tc.room || preview.Role != tc.role ||
				preview.Source != "live" || preview.Live == nil || preview.Live.PhysicalGB != 32 ||
				preview.Live.RawAvailableGB == nil || *preview.Live.RawAvailableGB != 24 ||
				preview.Live.MarginGB != 6 || preview.Live.RoomGB != tc.room || preview.Live.AllowanceSource != "" {
				t.Fatal(out.String())
			}
			after, err := q.HostMaintenanceStatus("host")
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(after.Policy, before.Policy) || !reflect.DeepEqual(after.ExternalMemory, before.ExternalMemory) {
				t.Fatal("dry-run changed policy or history", before, after)
			}

			output, _, err := captureUsageOutput(t, []string{"status", "--history", "--queue", server.URL, "--token", "test-only"})
			if err != nil || !strings.Contains(output, `"external_memory"`) {
				t.Fatal(output, err)
			}
		})
	}
}

func TestHostMaintenanceSharedProfileCLI(t *testing.T) {
	q, clock, _, _ := waitQueue(t)
	m := maintenanceCLIWorker("worker")
	m.CPUBudgetCores, m.HostMemoryBudgetGB = 2, 8
	if _, err := currentCLICheckin(q, clock, myce.Checkin{Machine: m}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer((myce.API{Queue: q, Token: "test-only"}).Handler())
	defer server.Close()
	t.Setenv("MYCE_TOKEN", "test-only")
	for _, args := range [][]string{
		{"drain", "host"},
		{"profile", "host", "--shared=true", "--interactive-reserve-gb", "3.5"},
	} {
		if err := hostMaintenanceCommand(t.Context(), append(args, "--queue", server.URL), &bytes.Buffer{}); err != nil {
			t.Fatal(err)
		}
	}
	status, err := q.HostMaintenanceStatus("host")
	if err != nil || status.Policy.SharedHost == nil || status.Policy.SharedHost.InteractiveReserveGB != 3.5 || status.Policy.Mode != "drained" || !status.Policy.LastResort {
		t.Fatal(status, err)
	}
	for _, args := range [][]string{
		{"profile", "host"}, {"profile", "host", "--shared=true"},
		{"profile", "host", "--shared=false", "--interactive-reserve-gb", "3"},
		{"status", "host", "--shared=true"},
	} {
		if err := hostMaintenanceCommand(t.Context(), args, &bytes.Buffer{}); err == nil {
			t.Error("accepted invalid profile options", args)
		}
	}
	if err := hostMaintenanceCommand(t.Context(), []string{"profile", "host", "--shared=false", "--queue", server.URL}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	status, err = q.HostMaintenanceStatus("host")
	if err != nil || status.Policy.SharedHost != nil || status.Policy.Mode != "drained" || !status.Policy.LastResort {
		t.Fatal(status, err)
	}
}

func TestHostMaintenanceManualMemoryCLI(t *testing.T) {
	q, clock, _, _ := waitQueue(t)
	m := maintenanceCLIWorker("worker")
	m.HostMemoryBudgetGB = 12
	if _, err := currentCLICheckin(q, clock, myce.Checkin{Machine: m}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer((myce.API{Queue: q, Token: "test-only"}).Handler())
	defer server.Close()
	t.Setenv("MYCE_TOKEN", "test-only")
	var out bytes.Buffer
	if err := hostMaintenanceCommand(t.Context(), []string{"budget", "host", "--dry-run", "--queue", server.URL}, &out); err != nil {
		t.Fatal(err)
	}
	var preview myce.HostBudgetSuggestion
	if err := json.Unmarshal(out.Bytes(), &preview); err != nil || preview.Source != "live" || preview.Live == nil || preview.Live.AllowanceSource != "manual_override" || preview.SuggestedGB != 12 {
		t.Fatal(out.String(), err)
	}
	for _, args := range [][]string{{"drain", "host"}, {"budget", "host", "--memory-budget-gb", "0"}} {
		if err := hostMaintenanceCommand(t.Context(), append(args, "--queue", server.URL), &bytes.Buffer{}); err != nil {
			t.Fatal(err)
		}
	}
	status, err := q.HostMaintenanceStatus("host")
	if err != nil || status.Policy.MemoryBudget.Measured || status.Policy.MemoryBudget.ManualOverride || status.Policy.MemoryBudget.GiB != 0 {
		t.Fatal(status, err)
	}
	if err := hostMaintenanceCommand(t.Context(), []string{"status", "host", "--memory-budget-measured=true"}, &bytes.Buffer{}); err == nil {
		t.Fatal("status accepted a mode mutation")
	}
}
