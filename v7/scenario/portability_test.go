package scenario

import (
	"bytes"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/cli"
	"mycelium/v7/contract"
)

func TestSubmitterPortabilityAndProjectHealth(t *testing.T) {
	f := newFleet(t, smallGPU, cpuBox, macGPU)
	holder := f.submit(gpu("fill-card", 16))
	f.until("CUDA card in use", f.machine("small-gpu-a").runsAny(holder.ID))
	t.Setenv("MYCE_NOTIFY", "")
	call := func(command string, args ...string) (string, string) {
		t.Helper()
		var out, stderr bytes.Buffer
		flags := append([]string{command, "--queue", f.srv.URL, "--token", f.token}, args...)
		if code := cli.Main(flags, nil, &out, &stderr); code != 0 {
			t.Fatalf("%s exit %d, stdout %q, stderr %q", command, code, out.String(), stderr.String())
		}
		return out.String(), stderr.String()
	}
	validate := func(p *contract.JobPortability) {
		t.Helper()
		if p == nil || p.FleetMachines != 3 || p.EligibleMachines != 1 || len(p.Blocked) != 2 {
			t.Fatalf("unexpected coverage %+v", p)
		}
		cpu, mac := p.Blocked[0], p.Blocked[1]
		if cpu.Machine != "cpu-b" || cpu.Cause != contract.CapacityVariant || !slices.Equal(cpu.Targets, []contract.ExecutionTarget{
			{OS: "linux", Arch: "amd64", Platform: "cpu"},
		}) || mac.Machine != "mac-c" || mac.Cause != contract.CapacityVariant || !slices.Contains(mac.Targets, contract.ExecutionTarget{
			OS: "darwin", Arch: "arm64", Platform: "metal",
		}) {
			t.Fatalf("unexpected blocked machines %+v", p.Blocked)
		}
	}
	alpha := gpu("alpha", 2)
	alpha.Project = "alpha"
	j := f.submit(alpha)
	validate(j.Portability)
	const impact = "darwin/arm64/metal via needs.platform could move the fleet from 0 to 1 jobs starting together"
	if !strings.Contains(strings.Join(j.Portability.Comparisons, " "), impact) {
		t.Fatalf("submit missing ranked comparison: %v", j.Portability.Comparisons)
	}
	id, runLine := call("run", "--project", "beta", "--gpu", "cuda", "--detach", "--", "echo", "hello")
	beta := strings.TrimSpace(id)
	if strings.Count(runLine, "\n") != 1 || !strings.Contains(runLine, "1 of 3 fleet machines eligible") ||
		!strings.Contains(runLine, "darwin/arm64/metal") || !strings.Contains(runLine, "linux/amd64/cpu") {
		t.Fatalf("run output stdout %q stderr %q", id, runLine)
	}
	f.tick()
	f.wait(6 * time.Second)
	f.tick()
	status, _ := call("status", j.ID, "--json")
	var got contract.Job
	if err := json.Unmarshal([]byte(status), &got); err != nil {
		t.Fatal(err)
	}
	validate(got.Portability)
	for _, block := range got.Portability.Blocked {
		if !block.Idle {
			t.Fatalf("missing corroborated idle capacity: %+v", block)
		}
	}
	statusText, _ := call("status", j.ID)
	wait, err := f.c.Wait(f.ctx, contract.WaitRequest{IDs: []string{j.ID}})
	if err != nil || len(wait.Jobs) != 1 || !slices.Equal(wait.Jobs[0].VariantAdvice, got.VariantAdvice) {
		t.Fatalf("wait differs from status: %+v %v", wait, err)
	}
	if !strings.Contains(statusText, "2 idle machines") || !strings.Contains(statusText, impact) {
		t.Fatalf("status: %s", statusText)
	}
	example, err := json.Marshal(got.Portability)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("run: %sstatus: %sJSON portability: %s", runLine, statusText, example)

	health := func() contract.HealthReport {
		t.Helper()
		raw, _ := call("health", "--project", "alpha", "--json")
		var report contract.HealthReport
		if err := json.Unmarshal([]byte(raw), &report); err != nil {
			t.Fatal(err)
		}
		return report
	}
	check := func(report contract.HealthReport, active bool) {
		t.Helper()
		if report.Project != "alpha" || report.Webhooks != nil || len(report.Machines) != 2 {
			t.Fatalf("unexpected scoped report %+v", report)
		}
		for _, row := range report.Machines {
			if row.Idle.Opportunity <= 0 || !slices.Equal(row.BlockedJobs[contract.CapacityVariant], []string{j.ID}) ||
				row.Missed[contract.CapacityVariant] != 1 || (len(row.Actions) > 0) != active {
				t.Fatalf("wrong project attribution: %+v", row)
			}
		}
	}
	current := health()
	check(current, true)
	healthText, _ := call("health", "--project", "alpha")
	if !strings.Contains(healthText, impact) || !strings.Contains(healthText, j.ID) || strings.Contains(healthText, beta) || !strings.Contains(healthText, "idle device or CPU pool hours these gaps kept you from") {
		t.Fatalf("health: %s", healthText)
	}
	if _, err := f.c.Cancel(f.ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	f.tick()
	f.restart()
	history := health()
	check(history, false)
	for i, row := range history.Machines {
		if row.Idle.Opportunity != current.Machines[i].Idle.Opportunity {
			t.Fatalf("idle span changed at cancellation or restart: before %+v, after %+v", current.Machines[i], row)
		}
	}
	var other contract.HealthReport
	if err := f.c.Call(f.ctx, http.MethodGet, "/api/health?project=unknown", nil, &other); err != nil || len(other.Machines) != 0 {
		t.Fatalf("unknown project: %+v, %v", other, err)
	}
}

func TestSubmitterPortabilityWarnsOnlyWhenPlacementBlocksCapacity(t *testing.T) {
	f := newFleet(t, cpuBox, macGPU)
	portable := f.submit(command("portable"))
	if p := portable.Portability; p != nil || f.job(portable.ID).Portability != nil {
		t.Fatalf("portable job has advice %+v", p)
	}
	legacy := command("legacy")
	legacy.AllowedMachines = []string{"cpu-a"}
	reasoned := command("reasoned")
	reasoned.Advanced = &contract.Advanced{Pin: &contract.Pin{Host: "cpu-a", Reason: "data_residency: local scratch"}}
	target := command("targeted")
	target.Targets = []contract.ExecutionTarget{{OS: "linux", Arch: "amd64", Platform: "cpu"}}
	for _, tc := range []struct {
		spec       contract.Spec
		field      string
		unreasoned bool
	}{
		{legacy, "allowed_machines", true},
		{reasoned, "allowed_machines", false},
		{target, "targets", true},
	} {
		j := f.submit(tc.spec)
		p := j.Portability
		if p == nil || p.EligibleMachines != 1 || len(p.Blocked) != 1 {
			t.Fatalf("%s: coverage %+v", tc.spec.Name, p)
		}
		b := p.Blocked[0]
		if b.Machine != "mac-b" || b.Cause != contract.CapacityPin ||
			!slices.Equal(b.Placement, []contract.PortabilityPlacement{{Field: tc.field, Unreasoned: tc.unreasoned}}) {
			t.Fatalf("%s: block %+v", tc.spec.Name, b)
		}
		var out, stderr bytes.Buffer
		if code := cli.Main([]string{"status", j.ID, "--queue", f.srv.URL, "--token", f.token}, nil, &out, &stderr); code != 0 ||
			!strings.Contains(out.String(), "blocks mac-b") || strings.Contains(out.String(), "without a reason") != tc.unreasoned {
			t.Fatalf("%s: status exited %d with stdout %q, stderr %q", tc.spec.Name, code, out.String(), stderr.String())
		}
	}
}
