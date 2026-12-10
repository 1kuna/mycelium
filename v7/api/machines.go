package api

import (
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// machineRow is one entry of status's machines section in r6.77's shape
// (per host: release, devices and extension_reports, where qualification
// state lives), filled from v7's machine view so consumers that read r6.77's
// machines keep working. v7's own fields follow. A proper v7 contract is
// planned separately (#2910).
type machineRow struct {
	ID               string            `json:"id"`
	HostID           string            `json:"host_id,omitempty"`
	Session          string            `json:"session"`
	Release          *machineRelease   `json:"release,omitempty"`
	Devices          []machineDevice   `json:"devices"`
	ExtensionReports []extensionReport `json:"extension_reports,omitempty"`
	GPU              string            `json:"gpu"`
	TotalMemoryGB    float64           `json:"total_memory_gb"`
	FreeMemoryGB     float64           `json:"free_memory_gb"`
	LastSeen         *time.Time        `json:"last_seen,omitempty"`
	Suspect          bool              `json:"suspect,omitempty"`
	Disabled         string            `json:"disabled,omitempty"`

	Role       string                    `json:"role,omitempty"`
	Fresh      bool                      `json:"fresh"`
	Silent     bool                      `json:"silent"`
	Lending    bool                      `json:"lending"`
	Inventory  contract.Inventory        `json:"inventory"`
	Sample     contract.Sample           `json:"sample"`
	Running    []contract.RunningAttempt `json:"running,omitempty"`
	DevicesOff map[string]string         `json:"devices_off,omitempty"`
}

// machineRelease is r6.77's RunningRelease: the release the worker runs.
// v7 versions carry the commit after "-g".
type machineRelease struct {
	Version string `json:"version"`
	Commit  string `json:"commit"`
}

// machineDevice is r6.77's MachineDevice for one accelerator.
type machineDevice struct {
	ID               string            `json:"id"`
	Platform         string            `json:"platform"`
	Identity         string            `json:"identity"`
	Fingerprint      string            `json:"fingerprint"`
	Selector         string            `json:"selector"`
	MemoryMode       string            `json:"memory_mode"`
	TotalMemoryGB    float64           `json:"total_memory_gb"`
	BudgetGB         float64           `json:"budget_gb"`
	FreeMemoryGB     float64           `json:"free_memory_gb"`
	UnifiedMemory    bool              `json:"unified_memory,omitempty"`
	Reason           string            `json:"reason,omitempty"`
	ExtensionReports []extensionReport `json:"extension_reports,omitempty"`
}

// extensionReport is r6.77's ExtensionReport: one registered extension's
// qualification on one platform of a host (Device empty, for cpu) or on
// one device.
type extensionReport struct {
	Device      string                    `json:"device,omitempty"`
	Host        string                    `json:"host,omitempty"`
	CheckState  string                    `json:"check_state,omitempty"`
	Target      *contract.ExecutionTarget `json:"target,omitempty"`
	Name        string                    `json:"name"`
	Version     string                    `json:"version"`
	Digest      string                    `json:"digest"`
	Platform    string                    `json:"platform"`
	Work        string                    `json:"work"`
	Fingerprint string                    `json:"fingerprint"`
	Setup       bool                      `json:"setup"`
	Qualified   bool                      `json:"qualified"`
	Reason      string                    `json:"reason,omitempty"`
}

// r6.77's report reasons.
const (
	reasonUnchecked   = "not yet checked on this device; run the extension check"
	reasonCheckFailed = "extension check failed on this device; run the extension check"
)

const gib = 1 << 30

func machineRows(v contract.View) []machineRow {
	out := []machineRow{}
	for _, m := range v.Machines {
		out = append(out, machineRowOf(v, m))
	}
	slices.SortFunc(out, func(a, b machineRow) int { return strings.Compare(a.ID, b.ID) })
	return out
}

func machineRowOf(v contract.View, m contract.MachineView) machineRow {
	r := machineRow{ID: m.ID, HostID: m.ID, Session: m.Session, Devices: []machineDevice{}, GPU: "cpu",
		TotalMemoryGB: float64(m.Inventory.RAMBytes) / gib, Suspect: m.Silent, Disabled: m.Off,
		Role: m.Role, Fresh: m.Fresh, Silent: m.Silent, Lending: m.Lending, Inventory: m.Inventory, Sample: m.Sample,
		Running: m.Running, DevicesOff: m.DevicesOff}
	if m.Version != "" {
		r.Release = &machineRelease{Version: m.Version}
		if _, c, ok := strings.Cut(m.Version, "-g"); ok {
			r.Release.Commit = c
		}
	}
	if !m.Sample.At.IsZero() {
		at := m.Sample.At
		r.LastSeen = &at
	}
	free := map[string]uint64{}
	for _, p := range m.Sample.Pools {
		free[p.Name] = p.FreeBytes
	}
	r.FreeMemoryGB = float64(free["ram"]) / gib
	r.ExtensionReports = reports(v, m, "cpu", "")
	for _, d := range m.Inventory.Devices {
		mode := "discrete"
		if d.Unified {
			mode = "unified"
		}
		md := machineDevice{ID: d.ID, Platform: d.Platform, Identity: d.Identity, Fingerprint: d.Fingerprint, Selector: d.Selector,
			MemoryMode: mode, TotalMemoryGB: float64(d.MemoryBytes) / gib, BudgetGB: float64(d.MemoryBytes) / gib,
			FreeMemoryGB: float64(free[d.ID]) / gib, UnifiedMemory: d.Unified, Reason: d.Fault}
		if md.Reason == "" {
			md.Reason = m.DevicesOff[d.ID]
		}
		if md.Reason == "" {
			if i := slices.IndexFunc(m.Sample.XPU, func(h contract.XPUHealth) bool { return h.Device == d.ID && h.BlocksStart() }); i >= 0 {
				md.Reason = m.Sample.XPU[i].State
			}
		}
		md.ExtensionReports = reports(v, m, d.Platform, d.ID)
		r.ExtensionReports = append(r.ExtensionReports, md.ExtensionReports...)
		r.Devices = append(r.Devices, md)
		if r.GPU == "cpu" {
			r.GPU = d.Platform
		}
	}
	return r
}

// reports is every registered extension's qualification on platform of
// machine m (on device, when set), as r6.77's worker reported it: one
// report per extension with a variant for this host's OS, architecture and
// platform. v7 decides qualification per host and variant: the machine's
// Ready list names "qualified:DIGEST/os/arch/platform/cards" once a check
// passed and "check_failed:..." while one has failed (contract.ReadyKey,
// contract.FailedKey); every device of that platform shares it.
func reports(v contract.View, m contract.MachineView, platform, device string) []extensionReport {
	k := m.Inventory.Kind
	var out []extensionReport
	for _, e := range v.Extensions {
		if !slices.ContainsFunc(e.Variants, func(x contract.ExtensionVariant) bool {
			t := x.Target
			return (t.OS == "" || t.OS == k.OS) && (t.Arch == "" || t.Arch == k.Arch) && t.Platform == platform
		}) {
			continue
		}
		prefix := e.Digest + "/" + k.OS + "/" + k.Arch + "/" + platform + "/"
		has := func(kind string) bool {
			return slices.ContainsFunc(m.Ready, func(s string) bool { return strings.HasPrefix(s, kind+":"+prefix) })
		}
		t := contract.ExecutionTarget{OS: k.OS, Arch: k.Arch, Platform: platform}
		r := extensionReport{Device: device, Host: m.ID, Target: &t, Name: e.Name, Version: e.Version, Digest: e.Digest,
			Platform: platform, Work: "extension:" + e.Name, Fingerprint: m.Inventory.Fingerprint}
		switch {
		case has("qualified"):
			r.Setup, r.Qualified, r.CheckState = true, true, "succeeded"
		case has("check_failed"):
			r.CheckState, r.Reason = "failed", reasonCheckFailed
		default:
			r.Reason = reasonUnchecked
		}
		out = append(out, r)
	}
	return out
}
