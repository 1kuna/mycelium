package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"strings"
	"time"

	"mycelium/internal/myce"
)

func (a CLI) host(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: myce host install|device|drain|disable|resume|status|budget|rebase-memory|placement|profile|role|clear-isolation")
	}
	action := args[0]
	if action == "device" {
		return a.hostDevice(ctx, args[1:])
	}
	f, authority := a.flags("host " + action)
	request := myce.HostMaintenanceRequest{Action: action}
	var wait, dryRun, shared, lastResort, measured bool
	var expectedReturn, role string
	var reserve, budget float64
	var cores int
	timeout := 30 * time.Second
	switch action {
	case "drain", "disable", "status":
		f.BoolVar(&wait, "wait", false, "wait for fresh workers and zero known work/cleanup")
		f.DurationVar(&timeout, "timeout", timeout, "bounded wait; timeout never releases custody")
		if action != "status" {
			f.StringVar(&request.Reason, "reason", "", "maintenance reason shown to affected jobs")
			f.StringVar(&expectedReturn, "expected-return", "", "recorded return time (RFC3339)")
		}
		if action == "disable" {
			f.BoolVar(&request.Stop, "stop", false, "disable and stop exact current attempts")
		}
	case "budget":
		f.IntVar(&cores, "cpu-budget-cores", 0, "queue-owned logical CPU allowance; zero uses detected capacity minus reserve")
		f.Float64Var(&budget, "memory-budget-gb", 0, "manual RAM cap or shared-host allowance")
		f.BoolVar(&measured, "memory-budget-measured", false, "derive a shared host's allowance from idle observations")
		f.BoolVar(&dryRun, "dry-run", false, "preview live RAM room or a shared host's measured allowance")
	case "placement":
		f.BoolVar(&lastResort, "last-resort", false, "prefer ordinary admissible hosts before this host")
	case "profile":
		f.BoolVar(&shared, "shared", false, "use shared interactive host profile")
		f.Float64Var(&reserve, "interactive-reserve-gb", 0, "interactive RAM reserve; required with --shared=true")
	case "role":
		f.StringVar(&role, "role", "", "host role: node, services or interactive")
	case "resume", "rebase-memory", "clear-isolation":
	default:
		return errors.New("unknown queue host action")
	}
	if err := ParseFlags(f, args[1:]); err != nil {
		return err
	}
	if f.NArg() != 1 {
		return errors.New("exactly one physical HOST is required")
	}
	if timeout <= 0 {
		return errors.New("timeout must be positive")
	}
	if expectedReturn != "" {
		expected, err := time.Parse(time.RFC3339, expectedReturn)
		if err != nil {
			return errors.New("--expected-return requires an RFC3339 timestamp")
		}
		request.ExpectedReturn = &expected
	}
	selected := map[string]bool{}
	f.Visit(func(v *flag.Flag) { selected[v.Name] = true })
	switch action {
	case "budget":
		if selected["cpu-budget-cores"] {
			request.CPUBudgetCores = &cores
		}
		if selected["memory-budget-gb"] {
			request.MemoryBudgetGB = &budget
		}
		if selected["memory-budget-measured"] {
			request.MemoryBudgetMeasured = &measured
		}
		edits := request.CPUBudgetCores != nil || request.MemoryBudgetGB != nil || request.MemoryBudgetMeasured != nil
		if dryRun && edits {
			return errors.New("--dry-run requires budget without explicit policy changes")
		}
		if !dryRun && !edits {
			return errors.New("budget requires --memory-budget-gb GiB or --cpu-budget-cores N")
		}
	case "placement":
		if !selected["last-resort"] {
			return errors.New("placement requires --last-resort=true|false")
		}
		request.LastResort = &lastResort
	case "profile":
		if !selected["shared"] || shared && reserve <= 0 || !shared && selected["interactive-reserve-gb"] {
			return errors.New("profile requires --shared=true --interactive-reserve-gb GiB, or --shared=false")
		}
		request.SharedHost = &myce.SharedHostProfile{InteractiveReserveGB: reserve}
	case "role":
		if !selected["role"] {
			return errors.New("role requires --role node|services|interactive")
		}
		request.Role = &role
	}
	authority.Owner = action != "status" && !dryRun
	c, err := a.connect(*authority)
	if err != nil {
		return err
	}
	defer c.close()
	path := "/api/hosts/" + url.PathEscape(f.Arg(0)) + "/maintenance"
	var status myce.HostMaintenanceStatus
	method := "POST"
	var input any = request
	if action == "status" || dryRun {
		method = "GET"
		input = nil
	}
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = c.Call(callCtx, method, path, input, &status)
	cancel()
	if err != nil {
		return err
	}
	if dryRun {
		suggestion, e := status.MeasuredBudgetSuggestion()
		if e != nil {
			return fmt.Errorf("budget suggestion: %w", e)
		}
		return json.NewEncoder(a.Out).Encode(suggestion)
	}
	if wait {
		status, err = waitHostMaintenance(ctx, c.Client, path, timeout)
	}
	if action == "status" && !wait && !status.Healthy {
		err = hostStatusError(status)
	}
	if encodeErr := json.NewEncoder(a.Out).Encode(status); encodeErr != nil {
		return encodeErr
	}
	return err
}

// Waiting only observes. Both deadline and pause are injectable; no timeout can
// discharge an attempt, a preparation or a pending daemon operation.
func waitHostMaintenance(ctx context.Context, c myce.Client, path string, timeout time.Duration) (myce.HostMaintenanceStatus, error) {
	clock := c.Clock
	if clock == nil {
		clock = myce.RealClock{}
	}
	pause := c.Pause
	if pause == nil {
		pause = sleep
	}
	deadline := clock.Now().Add(timeout)
	var status myce.HostMaintenanceStatus
	for {
		if err := ctx.Err(); err != nil {
			return status, err
		}
		remaining := deadline.Sub(clock.Now())
		if remaining <= 0 {
			return status, errors.New("host maintenance wait timed out; custody unchanged")
		}
		callCtx, cancel := context.WithTimeout(ctx, min(5*time.Second, remaining))
		var next myce.HostMaintenanceStatus
		err := c.Call(callCtx, "GET", path, nil, &next)
		cancel()
		if err != nil {
			return status, err
		}
		status = next
		if status.Quiescent {
			return status, nil
		}
		if err = pause(ctx, min(time.Second, remaining)); err != nil {
			return status, err
		}
	}
}

// Exit contract (#1187, docs/status.md): 0 healthy; 3 degraded, meaning fresh,
// consistent workers with explained faulty components; 1 missing, stale or
// inconsistent worker evidence. Stdout JSON is printed in every case.
func hostStatusError(status myce.HostMaintenanceStatus) error {
	if status.State != "degraded" {
		return errors.New("host health incomplete: missing, stale or inconsistent worker evidence")
	}
	return failure(3, "host degraded: "+strings.Join(status.DegradedReasons(), "; "))
}
