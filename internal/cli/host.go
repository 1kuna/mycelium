package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"strings"
	"time"

	"mycelium/internal/myce"
)

func (a CLI) host(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: myce host off|on|status|budget|rebase-memory|placement|profile|role|clear-isolation")
	}
	action := args[0]
	switch action {
	case "off", "on":
		return a.hostSwitch(ctx, action, args[1:])
	case "drain", "resume":
		return a.previousMenuBar(ctx, action, args[1:])
	case "disable":
		return myce.RemovedHostControl("myce host " + action)
	case "device":
		return myce.RemovedHostControl("myce host device")
	}
	f, authority := a.flags("host " + action)
	request := myce.HostMaintenanceRequest{Action: action}
	var wait, dryRun, shared, lastResort, measured bool
	var role string
	var reserve, budget float64
	var cores int
	timeout := 30 * time.Second
	switch action {
	case "status":
		f.BoolVar(&wait, "wait", false, "wait for fresh workers and zero known work/cleanup")
		f.DurationVar(&timeout, "timeout", timeout, "bounded wait; timeout never releases custody")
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
	host := f.Arg(0)
	if dryRun {
		suggestion, err := c.PreviewHostBudget(ctx, host)
		if err != nil {
			return err
		}
		return json.NewEncoder(a.Out).Encode(suggestion)
	}
	input := &request
	if action == "status" {
		input = nil
	}
	if !wait {
		timeout = 0
	}
	status, err := c.ObserveHostMaintenance(ctx, host, input, timeout)
	if status == nil {
		return err
	}
	if action == "status" && !wait && !status.Healthy {
		err = hostStatusError(*status)
	}
	if encodeErr := json.NewEncoder(a.Out).Encode(status); encodeErr != nil {
		return encodeErr
	}
	return err
}

// hostSwitch sets or clears the one off-limits switch for a machine, or with
// --device for one of its accelerators. Off withdraws unstarted offers and
// never stops running work; production waits for the host. On a device that
// a driver fault quarantined, on also clears the fault.
func (a CLI) hostSwitch(ctx context.Context, action string, args []string) error {
	usage := errors.New("usage: myce host off HOST [--device ID] [--reason TEXT] [--expected-return RFC3339] [--wait] | on HOST [--device ID]")
	f, authority := a.flags("host " + action)
	var device, reason, expectedReturn string
	var wait bool
	timeout := 30 * time.Second
	f.StringVar(&device, "device", "", "one accelerator by displayed ID or stable identity; the rest of the host keeps serving")
	if action == "off" {
		f.StringVar(&reason, "reason", "", "reason shown to affected jobs")
		f.StringVar(&expectedReturn, "expected-return", "", "recorded return time (RFC3339); machine only")
		f.BoolVar(&wait, "wait", false, "wait until the host's running work and cleanup have finished; machine only")
		f.DurationVar(&timeout, "timeout", timeout, "bounded wait; timeout never releases custody")
	}
	if err := ParseFlags(f, args); err != nil {
		return err
	}
	if f.NArg() != 1 {
		return usage
	}
	selected := false
	f.Visit(func(v *flag.Flag) { selected = selected || v.Name == "device" })
	if selected && strings.TrimSpace(device) == "" {
		return errors.New("--device needs a device ID or identity; omit it to switch the whole machine")
	}
	if device != "" && (expectedReturn != "" || wait) {
		return errors.New("--expected-return and --wait apply to a whole machine, not --device")
	}
	if timeout <= 0 {
		return errors.New("timeout must be positive")
	}
	request := myce.HostMaintenanceRequest{Action: "resume"}
	if action == "off" {
		request = myce.HostMaintenanceRequest{Action: "disable", Reason: reason}
	}
	if expectedReturn != "" {
		expected, err := time.Parse(time.RFC3339, expectedReturn)
		if err != nil {
			return errors.New("--expected-return requires an RFC3339 timestamp")
		}
		request.ExpectedReturn = &expected
	}
	authority.Owner = true
	c, err := a.connect(*authority)
	if err != nil {
		return err
	}
	defer c.close()
	host := f.Arg(0)
	if device != "" {
		status, err := c.SwitchDevice(ctx, host, device, action == "off", reason)
		if err != nil {
			return err
		}
		return json.NewEncoder(a.Out).Encode(status)
	}
	if !wait {
		timeout = 0
	}
	status, err := c.ObserveHostMaintenance(ctx, host, &request, timeout)
	if status == nil {
		return err
	}
	if encodeErr := json.NewEncoder(a.Out).Encode(status); encodeErr != nil {
		return encodeErr
	}
	return err
}

// previousMenuBar serves, for one release, the exact requests the previous
// release's menu-bar app sends: Not now (`host drain HOST --reason` with its
// reason) and Lend again (`host resume HOST`). Not now keeps the drained state
// that app reads as its own pause, owned by the menu bar instead of an
// operator, so its toggle keeps working until it is updated. Every other
// drain or resume is refused with the replacement.
func (a CLI) previousMenuBar(ctx context.Context, action string, args []string) error {
	f, authority := a.flags("host " + action)
	var reason string
	if action == "drain" {
		f.StringVar(&reason, "reason", "", "")
	}
	if err := ParseFlags(f, args); err != nil || f.NArg() != 1 || action == "drain" && reason != myce.MenuBarNotNowReason {
		return myce.RemovedHostControl("myce host " + action)
	}
	request := myce.HostMaintenanceRequest{Action: "resume"}
	if action == "drain" {
		request = myce.HostMaintenanceRequest{Action: "drain", DrainOwner: myce.MenuBarDrainOwner, Reason: reason}
	}
	authority.Owner = true
	c, err := a.connect(*authority)
	if err != nil {
		return err
	}
	defer c.close()
	status, err := c.ObserveHostMaintenance(ctx, f.Arg(0), &request, 0)
	if status == nil {
		return err
	}
	return json.NewEncoder(a.Out).Encode(status)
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
