package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
)

func TestRequirementReasonsAdapterAndProfileSubmission(t *testing.T) {
	binary := devTestBinary(t)
	state := t.TempDir()
	d, err := myce.StartDev(myce.DevConfig{EnvironmentCacheLimit: 1 << 30, Address: "127.0.0.1:0", Database: filepath.Join(state, "queue.db"), Checkpoints: filepath.Join(state, "checkpoints"), FileStore: filepath.Join(state, "files"), Token: "reasons-fixture", GPU: "cpu", Workers: 1, Interval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, cancel := context.WithTimeout(context.Background(), devTestTimeout)
	defer cancel()
	var host string
	wait(t, ctx, func() bool {
		s, err := status(ctx, d.Client())
		if err == nil && len(s.Machines) == 1 {
			host = s.Machines[0].ID
			return true
		}
		return false
	})
	for _, format := range []string{"adapter", "profile"} {
		t.Run(format, func(t *testing.T) {
			root := t.TempDir()
			if err := os.Mkdir(filepath.Join(root, "source"), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, "source", "run.sh"), []byte("printf ok > result\n"), 0600); err != nil {
				t.Fatal(err)
			}
			text := strings.Replace(cpuAdapterYAML("source"), "    source:", fmt.Sprintf("    allowed_machines: [%q]\n    requirement_reasons: {host: 'private explanation /private/input'}\n    source:", host), 1)
			if format == "profile" {
				text = fmt.Sprintf("name: work\nproject: test\nclass: experiment\nsource: {directory: source}\nrun: {command: [sh, run.sh]}\nneeds: {cpu_cores: 1, memory_gb: 0.25, platform: cpu}\ntargets: [{os: %s, arch: %s, platform: cpu}]\noutputs: {result: results}\ncheck: [test, -s, result]\nallowed_machines: [%q]\nrequirement_reasons: {host: 'private explanation /private/input'}\n", runtime.GOOS, runtime.GOARCH, host)
			}
			file := filepath.Join(root, format+".yaml")
			if err := os.WriteFile(file, []byte(text), 0600); err != nil {
				t.Fatal(err)
			}
			command := exec.CommandContext(ctx, binary, "run", "--"+format, file, "--queue", d.URL, "--key", "reason-"+format)
			command.Dir = root
			command.Env = append(os.Environ(), "MYCE_TOKEN=reasons-fixture", "MYCE_NOTIFY=")
			var stderr bytes.Buffer
			command.Stderr = &stderr
			out, err := command.Output()
			if err != nil {
				t.Fatal("submission", err, &stderr)
			}
			var receipt profileReceipt
			if err := json.Unmarshal(out, &receipt); err != nil || receipt.Spec.RequirementReasons["host"] != "private explanation /private/input" {
				t.Fatal("receipt lost authored map", err)
			}
			var saved profileReceipt
			path := filepath.Join(root, ".mycelium", "receipts", authoring.Digest([]string{receipt.Project, receipt.Key}), "receipt.json")
			if err := readProfileJSON(path, &saved); err != nil || saved.Spec.RequirementReasons["host"] != receipt.Spec.RequirementReasons["host"] {
				t.Fatal("durable receipt lost map", err)
			}
			wantReasons := []myce.RequirementReasonStatus{
				{Constraint: "host", ReasonSource: "authored", Source: "spec.requirement_reasons[host]"},
				{Constraint: "target", ReasonSource: "missing", Source: "spec.requirement_reasons[target]"},
			}
			got, err := d.Client().Wait(ctx, receipt.JobID)
			if err != nil || got.State != "succeeded" || !slices.Equal(got.RequirementReasons, wantReasons) || len(got.Spec.RequirementReasons) != 0 {
				t.Fatal("job GET lost safe reason/provenance", got.RequirementReasons, err)
			}
			var snapshot myce.Snapshot
			err = d.Client().Call(ctx, "GET", "/api/status?jobs=all&sections=jobs", nil, &snapshot)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, j := range snapshot.Jobs {
				if j.ID == receipt.JobID {
					found = slices.Equal(j.RequirementReasons, wantReasons)
					data, _ := json.Marshal(j)
					if bytes.Contains(data, []byte("private explanation /private/input")) {
						t.Fatal("raw prose leaked in status")
					}
				}
			}
			if !found {
				t.Fatal("status lost reason provenance")
			}
		})
	}
}

func TestRequirementReasonsRawJobStaleInventory(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), devTestTimeout)
	defer cancel()
	const host = "fixture-worker"
	// Raw job YAML has only the shared Spec field, not the legacy request map.
	raw := filepath.Join(t.TempDir(), "job.yaml")
	text := fmt.Sprintf("name: raw-reason\nproject: test\nclass: experiment\nrun: {command: [echo, ok]}\nneeds: {cpu_cores: 1, memory_gb: 1, platform: cpu}\nallowed_machines: [%q]\nrequirement_reasons: {host: 'data_residency: private raw-job explanation'}\n", host)
	if err := os.WriteFile(raw, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	// Exercise stale then fresh inventory with a controlled queue clock, so the
	// retry classification is checked on every run instead of only under load.
	q, clock, _, _ := waitQueue(t)
	machine := myce.Machine{ID: host, HostID: "reasons-host", Session: "reasons-session", GPU: "cpu", CPUIsolation: "select-none",
		Capabilities:       []string{"native_isolation_landlock", "native_isolation_seatbelt"},
		HostMemoryMeasured: true, HostAvailableMemoryGB: 16, FreeHostMemoryGB: 16,
		CapabilityProfile: &myce.CapabilityProfile{OS: runtime.GOOS, Arch: runtime.GOARCH,
			LogicalCPUs: 8, SystemMemoryBytes: 16 << 30, MemoryLayout: "separate"}}
	checkin := myce.Checkin{Machine: machine}
	if _, err := currentCLICheckin(q, clock, checkin); err != nil {
		t.Fatal(err)
	}
	clock.advance(time.Hour)
	server := httptest.NewServer(myce.API{Queue: q, Token: "reasons-fixture"}.Handler())
	defer server.Close()
	staleObserved := false
	wait(t, ctx, func() bool {
		var report bytes.Buffer
		err := specCommand([]string{"check", "--resolve", "--json", "--queue", server.URL, "--token", "reasons-fixture", raw}, &report, &report)
		if strings.Contains(report.String(), "Host pin is a placement preference") || strings.Contains(report.String(), "private raw-job") {
			t.Fatal("raw-job explanation ignored or leaked", &report)
		}
		if err == nil {
			if !staleObserved {
				t.Fatal("raw-job resolve did not exercise stale inventory")
			}
			return true
		}
		var observation myce.ResolveReport
		if json.Unmarshal(report.Bytes(), &observation) != nil || len(observation.Targets) != 1 || observation.Targets[0].Machine != host || observation.Targets[0].Freshness != "stale" || observation.Hold == nil || observation.Hold.Kind != "unknown_observation" || observation.Hold.Reason != "a required observation is missing or stale" || !strings.HasPrefix(observation.Hold.Detail, "inventory is missing or stale") || len(observation.Findings) != 0 {
			t.Fatal("raw-job resolve", err, &report)
		}
		staleObserved = true
		if _, err := currentCLICheckin(q, clock, checkin); err != nil {
			t.Fatal(err)
		}
		return false
	})
}
