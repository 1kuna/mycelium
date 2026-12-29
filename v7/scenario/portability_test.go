package scenario

import (
	"bytes"
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/cli"
	"mycelium/v7/contract"
)

func TestSubmitterPortabilityAndProjectHealth(t *testing.T) {
	t.Parallel()
	f := newFleet(t, smallGPU, cpuBox, macGPU)
	holder := f.submit(gpu("fill-card", 16))
	f.until("CUDA card in use", f.machine("small-gpu-a").runsAny(holder.ID))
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
	id, runLine := call("run", "--project", "beta", "--gpu", "cuda", "--name", "hello", "--portable=false", "--detach", "--", "echo", "hello")
	beta := strings.TrimSpace(id)
	if beta == "" || runLine != "" {
		t.Fatalf("detached run stdout %q stderr %q", id, runLine)
	}
	rawBeta, _ := call("status", beta, "--json")
	var submitted contract.Job
	if err := json.Unmarshal([]byte(rawBeta), &submitted); err != nil {
		t.Fatal(err)
	}
	validate(submitted.Portability)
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
	rawIdle, _ := call("status", "--sections", "idle")
	var report struct {
		Idle struct {
			Slots []struct{ Machine, Slot, Job, Owner, Next string }
		}
	}
	if err := json.Unmarshal([]byte(rawIdle), &report); err != nil {
		t.Fatal(err)
	}
	actions := map[string]string{}
	for _, slot := range report.Idle.Slots {
		if slot.Job == j.ID && slot.Owner == "consumer" {
			actions[slot.Machine+"/"+slot.Slot] = slot.Next
		}
	}
	if !strings.Contains(actions["cpu-b/cpu"], "targeting cpu") || !strings.Contains(actions["mac-c/metal:0"], "targeting metal") {
		t.Fatalf("idle slot guidance: %s", rawIdle)
	}
	statusText, _ := call("status", j.ID)
	wait, err := f.c.Wait(f.ctx, contract.WaitRequest{IDs: []string{j.ID}})
	planAdvice := got.VariantAdvice[len(got.Portability.Comparisons):]
	if err != nil || len(wait.Jobs) != 1 || !slices.Equal(wait.Jobs[0].VariantAdvice, planAdvice) {
		t.Fatalf("wait advice differs from the plan's %v: %+v %v", planAdvice, wait, err)
	}
	if !strings.Contains(statusText, j.ID+" queued") || strings.Contains(statusText, "Portability:") ||
		strings.Contains(statusText, impact) || !strings.Contains(strings.Join(got.VariantAdvice, " "), impact) {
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
		if report.Project != "alpha" || report.Webhooks != nil || len(report.Machines) != 3 { // also the spare cores beside the busy GPU
			t.Fatalf("unexpected scoped report %+v", report)
		}
		for _, row := range report.Machines {
			if row.Opportunity <= 0 || !slices.Equal(row.BlockedJobs[contract.CapacityVariant], []string{j.ID}) ||
				row.Missed[contract.CapacityVariant] != 1 || (len(row.Actions) > 0) != active {
				t.Fatalf("wrong project attribution: %+v", row)
			}
		}
	}
	current := health()
	check(current, true)
	if len(planAdvice) == 0 || len(current.Waiting) != 1 || !slices.Equal(current.Waiting[0].VariantAdvice, planAdvice) {
		t.Fatalf("health advice differs from the plan's %v: %+v", planAdvice, current.Waiting)
	}
	healthText, _ := call("health", "--project", "alpha")
	if !strings.Contains(healthText, planAdvice[0]) || strings.Contains(healthText, impact) || !strings.Contains(healthText, j.ID) ||
		strings.Contains(healthText, beta) || !strings.Contains(healthText, "idle device or CPU pool hours these gaps kept you from") {
		t.Fatalf("health: %s", healthText)
	}
	if _, err := f.c.CancelInProject(f.ctx, j.ID, j.Spec.Project); err != nil {
		t.Fatal(err)
	}
	f.tick()
	f.restart()
	history := health()
	check(history, false)
	for i, row := range history.Machines {
		if row.Opportunity != current.Machines[i].Opportunity {
			t.Fatalf("idle span changed at cancellation or restart: before %+v, after %+v", current.Machines[i], row)
		}
	}
	var other contract.HealthReport
	if err := f.c.Call(f.ctx, http.MethodGet, "/api/health?project=unknown", nil, &other); err != nil || len(other.Machines) != 0 {
		t.Fatalf("unknown project: %+v, %v", other, err)
	}
}

func TestSubmitterPortabilityWarnsOnlyWhenPlacementBlocksCapacity(t *testing.T) {
	t.Parallel()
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
		var got contract.Job
		if code := cli.Main([]string{"status", j.ID, "--json", "--queue", f.srv.URL, "--token", f.token}, nil, &out, &stderr); code != 0 ||
			json.Unmarshal(out.Bytes(), &got) != nil || got.Portability == nil || len(got.Portability.Blocked) != 1 {
			t.Fatalf("%s: status exited %d with stdout %q, stderr %q", tc.spec.Name, code, out.String(), stderr.String())
		}
		// A plan can run between the two replies and adds what it knows.
		got.Portability.Blocked[0].Idle, got.Portability.Comparisons = b.Idle, p.Comparisons
		if !reflect.DeepEqual(got.Portability, p) {
			t.Fatalf("%s: status reports %+v, submit reported %+v", tc.spec.Name, got.Portability, p)
		}
	}
}

func TestFleetHealthRetainsOpportunityOnOccupiedCard(t *testing.T) {
	f := newFleet(t, smallGPU, smallGPU)
	spare := f.machine("small-gpu-a")
	full := f.machine("small-gpu-b")
	on := func(name string, memory float64, host string) contract.Spec {
		s := gpu(name, memory)
		s.Needs.HostMemoryGB = 2
		s.AllowedMachines = []string{host}
		return s
	}
	shared := f.submit(on("sharing-card", 2, spare.id))
	holder := f.submit(on("holding-card", 16, full.id))
	f.until("both CUDA cards in use", func() bool { return spare.runs(shared.ID) && full.runs(holder.ID) })
	call := func(args ...string) string {
		t.Helper()
		var stdout, stderr bytes.Buffer
		flags := append([]string{args[0], "--queue", f.srv.URL, "--token", f.token}, args[1:]...)
		if code := cli.Main(flags, nil, &stdout, &stderr); code != 0 {
			t.Fatalf("CLI exit %d, stdout %q, stderr %q", code, &stdout, &stderr)
		}
		return stdout.String()
	}
	health := func(args ...string) contract.HealthReport {
		t.Helper()
		var report contract.HealthReport
		if err := json.Unmarshal([]byte(call(append([]string{"health"}, args...)...)), &report); err != nil {
			t.Fatal(err)
		}
		return report
	}
	liveSlot := func(job string) bool {
		t.Helper()
		var status struct {
			Idle struct {
				Slots []struct{ Machine, Slot, Job string }
			}
		}
		if err := json.Unmarshal([]byte(call("status", "--sections", "idle")), &status); err != nil {
			t.Fatal(err)
		}
		for _, s := range status.Idle.Slots {
			if s.Machine == spare.id && s.Slot == "cuda:0" && s.Job == job {
				return true
			}
		}
		return false
	}
	row := func(report contract.HealthReport) contract.MachineHealth {
		t.Helper()
		for _, m := range report.Machines {
			if m.ID == spare.id {
				return m
			}
		}
		t.Fatalf("missing %s in %+v", spare.id, report.Machines)
		return contract.MachineHealth{}
	}
	wait := on("waiting-for-holder", 4, full.id)
	wait.Project = "waiting-project"
	waiter := f.submit(wait)
	f.wait(6 * time.Second)
	if j := f.job(waiter.ID); j.State != contract.StateQueued || !spare.runs(shared.ID) {
		t.Fatalf("fixture did not leave demand waiting beside an occupied card: %s", j.State)
	}
	current := row(health("--json"))
	before := row(health("--project", wait.Project, "--json")).Opportunity
	if before <= 0 || slices.ContainsFunc(current.Devices, func(d contract.DeviceFit) bool { return d.Slot == "cuda:0" }) {
		t.Fatalf("missing evidence on the occupied card: %+v; allocation %+v; status %s",
			current, spare.attempt(shared.ID).launch, call("status", "--sections", "idle,jobs"))
	}
	if !liveSlot(waiter.ID) {
		t.Fatal("live idle snapshot missing waiting job")
	}
	if err := full.exit(holder.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.until("waiting job starts after holder releases", full.runsAny(waiter.ID))
	f.restart()
	f.tick()
	if liveSlot(waiter.ID) {
		t.Fatal("live idle snapshot still shows released demand")
	}
	scoped := row(health("--project", wait.Project, "--json"))
	if len(scoped.IdleBy) != 0 || scoped.Opportunity < before {
		t.Fatalf("project report lost its own hours or exposed the fleet's: %+v", scoped)
	}
	if unrelated := health("--project", "unrelated", "--json"); len(unrelated.Machines) != 0 {
		t.Fatalf("other project's evidence exposed: %+v", unrelated.Machines)
	}
}
