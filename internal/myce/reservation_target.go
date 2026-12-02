package myce

import (
	"errors"
	"slices"
	"strings"
	"time"
)

// ComponentExclusion is a reservation's target. It is what remains of
// component exclusions (removed under MY-69, single-path item 10); the
// reservation records keep its JSON shape until item 13 removes them.
type ComponentExclusion struct {
	Selector  string            `json:"selector"`
	Reason    string            `json:"reason"`
	SetBy     string            `json:"set_by"`
	UpdatedAt time.Time         `json:"updated_at"`
	Revision  uint64            `json:"revision"`
	Active    bool              `json:"active"`
	Host      string            `json:"host,omitempty"`
	Kind      string            `json:"kind,omitempty"`
	Platform  string            `json:"platform,omitempty"`
	Devices   []ExclusionDevice `json:"devices,omitempty"`
}

type ExclusionDevice struct {
	Platform string `json:"platform"`
	Identity string `json:"identity"`
}

// Selectors deliberately use a small, literal grammar rather than globs or a
// general expression language. Device names in durable selectors are identities.
func parseComponentSelector(selector string) (ComponentExclusion, []string, error) {
	p := ComponentExclusion{}
	fields := map[string]string{}
	for _, field := range strings.Split(selector, ";") {
		key, value, ok := strings.Cut(field, "=")
		if !ok || value == "" || fields[key] != "" || strings.TrimSpace(value) != value {
			return p, nil, errors.New("selector requires host=HOST, kind=gpu, platform=PLATFORM, or host=HOST;devices=ID,ID")
		}
		switch key {
		case "host", "kind", "platform", "devices":
			fields[key] = value
		default:
			return p, nil, errors.New("unknown component selector field")
		}
	}
	p.Host, p.Kind, p.Platform = fields["host"], fields["kind"], fields["platform"]
	if p.Kind != "" && p.Kind != "gpu" {
		return p, nil, errors.New("kind must be gpu (all accelerators); use host budget for CPU/RAM reservations")
	}
	if p.Platform != "" && (!validGPU(p.Platform) || p.Platform == "cpu") {
		return p, nil, errors.New("platform must be an accelerator platform; use host budget for CPU/RAM reservations")
	}
	var devices []string
	if fields["devices"] != "" {
		devices = strings.Split(fields["devices"], ",")
		if p.Host == "" || p.Kind != "" || p.Platform != "" || slices.Contains(devices, "") {
			return p, nil, errors.New("devices requires a host and cannot combine with kind or platform")
		}
	}
	if p.Kind != "" && p.Platform != "" {
		return p, nil, errors.New("choose kind or platform")
	}
	p.Selector = p.canonicalSelector(devices)
	return p, devices, nil
}

func (p ComponentExclusion) canonicalSelector(devices []string) string {
	var fields []string
	if p.Host != "" {
		fields = append(fields, "host="+p.Host)
	}
	if p.Kind != "" {
		fields = append(fields, "kind="+p.Kind)
	}
	if p.Platform != "" {
		fields = append(fields, "platform="+p.Platform)
	}
	if len(devices) > 0 {
		devices = slices.Clone(devices)
		slices.Sort(devices)
		fields = append(fields, "devices="+strings.Join(slices.Compact(devices), ","))
	}
	return strings.Join(fields, ";")
}

func (p ComponentExclusion) wholeHost() bool {
	return p.Host != "" && p.Kind == "" && p.Platform == "" && len(p.Devices) == 0
}

// Resolve once against stable inventory and retained device policy.
func (q *Queue) resolveComponentSelector(selector string) (ComponentExclusion, error) {
	p, devices, err := parseComponentSelector(selector)
	if err != nil {
		return p, err
	}
	if p.Host != "" {
		if err := q.validateMachineNames([]string{p.Host}); err != nil {
			return p, err
		}
	}
	if len(devices) == 0 {
		return p, nil
	}
	status := q.hostMaintenanceStatus(p.Host)
	var identities []string
	for _, name := range devices {
		d, err := status.ResolveDevice(name)
		if err != nil {
			return p, err
		}
		ref := ExclusionDevice{Platform: d.Platform, Identity: d.Identity}
		if !slices.Contains(p.Devices, ref) {
			p.Devices = append(p.Devices, ref)
		}
		identities = append(identities, d.Identity)
	}
	p.Selector = p.canonicalSelector(identities)
	slices.SortFunc(p.Devices, func(a, b ExclusionDevice) int {
		return strings.Compare(a.Platform+":"+a.Identity, b.Platform+":"+b.Identity)
	})
	return p, nil
}

func (p ComponentExclusion) matchesComponent(host, platform, identity string) bool {
	if p.Host != "" && p.Host != host {
		return false
	}
	return p.wholeHost() || platform != "cpu" && (p.Kind == "gpu" || p.Platform != "" && p.Platform == platform || slices.Contains(p.Devices, ExclusionDevice{Platform: platform, Identity: identity}))
}
