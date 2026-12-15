package plan

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"mycelium/v7/contract"
)

// Use the same cold declaration for idle-slot advice and ranked comparisons.
// Preserve the requested width and carry device bytes onto RAM for a CPU port.
func ported(v contract.Variant, target contract.ExecutionTarget) contract.Variant {
	v.Target = target
	if target.Platform == "cpu" {
		v.FirstRunHost = contract.AddBytes(v.FirstRunHost, max(v.FirstRunDevice, v.MinDeviceBytes))
		v.Exclusive = v.Exclusive && v.Cards == 0
		v.Cards, v.MinDeviceBytes, v.FirstRunDevice = 0, 0, 0
	} else {
		v.Cards = max(1, v.Cards)
	}
	return v
}

// PortAdvice is bound to one committed snapshot. Readers share each
// comparison and never run it while holding the queue lock.
type PortAdvice func(string, []string) []string

type entryKey struct {
	project, name string
	work          contract.WorkKey
}

func entry(j contract.JobView) entryKey {
	return entryKey{j.Project, cmp.Or(j.Entry, j.Group, j.ID), j.Work}
}

func ComparePorts(s contract.Snapshot, base contract.Plan) PortAdvice {
	if !slices.ContainsFunc(base.Ranked, func(id string) bool { return canAdvise(base.Reasons[id].Code) }) {
		return nil
	}
	index := sync.OnceValue(func() map[string]func() []string {
		// Inspect room before grants so a port that displaces another piece is
		// visible too. Keep the submitter’s selectors when pricing a port alone.
		p := newPass(&s)
		targets := map[entryKey]map[contract.ExecutionTarget]bool{}
		for _, j := range p.order {
			if !j.v.Ready || j.v.Reason != nil || !canAdvise(base.Reasons[j.v.ID].Code) {
				continue
			}
			key := entry(*j.v)
			allowed, restricted := s.Policy.Allow[j.v.Project]
			for _, m := range p.machines {
				if restricted && !slices.Contains(allowed, m.v.ID) {
					continue
				}
				for _, a := range p.opportunities(j, j, m) {
					if a.code != missingVariant || a.diskWait {
						continue
					}
					if targets[key] == nil {
						targets[key] = map[contract.ExecutionTarget]bool{}
					}
					kind := m.v.Inventory.Kind
					targets[key][contract.ExecutionTarget{OS: kind.OS, Arch: kind.Arch, Platform: a.platform}] = true
				}
			}
		}
		byEntry := map[entryKey]func() []string{}
		for key, kinds := range targets {
			byEntry[key] = sync.OnceValue(func() []string {
				var lines []string
				for target := range kinds {
					lines = append(lines, pricePort(s, base, key, target))
				}
				slices.Sort(lines)
				return lines
			})
		}
		result := map[string]func() []string{}
		for _, j := range s.Jobs {
			if compare := byEntry[entry(j)]; compare != nil && j.State == contract.StateQueued {
				result[j.ID] = compare
				if j.Group != "" {
					result[j.Group] = compare
				}
			}
		}
		return result
	})
	return func(id string, advice []string) []string {
		if compare := index()[id]; compare != nil {
			return slices.Concat(compare(), advice)
		}
		return advice
	}
}

func pricePort(s contract.Snapshot, base contract.Plan, key entryKey, target contract.ExecutionTarget) string {
	s.Jobs = slices.Clone(s.Jobs)
	field := "needs.platform"
	checks := []string{"lock", "smoke test", "output comparison"}
	var production, resume bool
	for i := range s.Jobs {
		j := &s.Jobs[i]
		if j.State != contract.StateQueued || entry(*j) != key {
			continue
		}
		if slices.ContainsFunc(j.Variants, func(v contract.Variant) bool {
			return v.Target.On(contract.MachineKind{OS: target.OS, Arch: target.Arch}) == target
		}) {
			continue
		}
		field = cmp.Or(j.PortField, field)
		production = production || j.Class == "production"
		resume = resume || j.Resumable
		original := j.Variants
		j.Variants = slices.Clip(original)
		for _, v := range original {
			j.Variants = append(j.Variants, ported(v, target))
		}
	}
	if production {
		checks = append(checks, "production parity")
	}
	if resume {
		checks = append(checks, "restore compatibility")
	}
	candidate := New().Plan(s)
	change := map[string]int{}
	for _, st := range base.Starts {
		change[st.Job]--
	}
	for _, st := range candidate.Starts {
		change[st.Job]++
	}
	type delta struct{ added, lost int }
	tiers := map[int]delta{}
	for _, j := range s.Jobs {
		if change[j.ID] == 0 {
			continue
		}
		tier := contract.JobTier(j.Class, j.Priority)
		d := tiers[tier]
		if change[j.ID] > 0 {
			d.added++
		} else {
			d.lost++
		}
		tiers[tier] = d
	}
	var detail []string
	for _, tier := range slices.Sorted(maps.Keys(tiers)) {
		d := tiers[tier]
		detail = append(detail, fmt.Sprintf("tier %d adds %d, displaces %d", tier, d.added, d.lost))
	}
	result := fmt.Sprintf("%d to %d jobs starting together", len(base.Starts), len(candidate.Starts))
	if len(detail) > 0 {
		result += " (" + strings.Join(detail, ", ") + ")"
	}
	return fmt.Sprintf("%s for %s/%s/%s via %s could move the fleet from %s after %s.", key.name, target.OS, target.Arch, target.Platform, field, result, strings.Join(checks, ", "))
}
