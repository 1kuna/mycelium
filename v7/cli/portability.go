package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"mycelium/v7/author"
	"mycelium/v7/contract"
	"mycelium/v7/env"
)

func projectPortability(ctx context.Context, s stdio, a *authority, base adviceRequest, path, entry string, all, summary bool) error {
	names := []string{entry}
	if all {
		var err error
		names, err = author.AdapterEntries(path)
		if err != nil {
			return err
		}
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	reports := make(map[string]env.PortabilityReport)
	approvals := make(map[string][]contract.ParityApproval)
	var failures []error
	for _, name := range names {
		body := base
		body.Coverage = true
		label := base.Extension
		project, extension := base.Project, base.Extension
		if label == "" {
			sub, err := author.Advice(ctx, path, name, nil)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				failures = append(failures, fmt.Errorf("%s %s: %w", path, name, err))
				continue
			}
			if sub.Spec.AuthoringOrigin != "adapter" {
				return errors.New("--adapter requires an adapter file")
			}
			body.Spec, body.Recipe = &sub.Spec, sub.Extension
			project, extension = sub.Spec.Project, sub.Spec.Extension
			if sub.Extension != nil {
				extension = sub.Extension.Name
			}
			label = cmpOr(name, sub.Spec.Name)
		}
		var report env.PortabilityReport
		if err := c.Call(ctx, http.MethodPost, "/api/portability", body, &report); err != nil {
			return fmt.Errorf("%s: %w", label, err)
		}
		if extension != "" {
			rows, loaded := approvals[project]
			if project != "" && !loaded {
				if err := c.Call(ctx, http.MethodGet, "/api/parity?project="+url.QueryEscape(project), nil, &rows); err != nil {
					return fmt.Errorf("%s: read parity: %w", label, err)
				}
				approvals[project] = rows
			}
			extensionName, _, _ := strings.Cut(extension, "@")
			showParity(&report, project, "extension:"+extensionName, rows)
		}
		if summary {
			if _, err := fmt.Fprintf(s.out, "%s  %s\n", label, portabilitySummary(report)); err != nil {
				return err
			}
		} else {
			reports[label] = report
		}
	}
	if !summary {
		if err := printJSON(s.out, reports); err != nil {
			return err
		}
	}
	return errors.Join(failures...)
}

var plainProjectArg = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

// One wildcard variant can run on several concrete kinds. Approval follows
// the granted kind, independently of current availability and native checks.
func showParity(report *env.PortabilityReport, project, work string, rows []contract.ParityApproval) {
	projectArg := project
	if !plainProjectArg.MatchString(project) {
		projectArg = "PROJECT"
	}
	action := "after comparing outputs: myce parity add --project " + projectArg + " --work " + work + " --evidence JOB_ID"
	for i := range report.Targets {
		t := &report.Targets[i]
		if project == "" {
			t.Parity = "check parity with --project PROJECT"
			continue
		}
		t.Parity = ""
		for j := range t.Hosts {
			h := &t.Hosts[j]
			target := cmp.Or(h.Target, &t.Target)
			if target.OS == "" || target.Arch == "" || target.Platform == "" {
				h.Parity = "unknown"
				continue
			}
			if slices.ContainsFunc(rows, func(p contract.ParityApproval) bool {
				return p.Project == project && p.Work == work && p.Evidence != "" && target.MatchesKind(p.Kind)
			}) {
				h.Parity = "recorded"
				continue
			}
			h.Parity = "missing"
			t.Parity = action
		}
	}
}

func targetLabel(t contract.ExecutionTarget) string {
	return cmpOr(t.OS, "*") + "/" + cmpOr(t.Arch, "*") + "/" + t.Platform
}

// Keep qualification and preparation on the same host as the admission
// decision. A blocked host's cached recipe cannot qualify another host.
func portabilitySummary(r env.PortabilityReport) string {
	states := make(map[string][]string)
	for _, t := range r.FleetTargets {
		states[targetLabel(t)] = nil
	}
	var actions []string
	for _, requirement := range r.Requirements {
		actions = append(actions, requirement.Constraint+" restricted ("+requirement.Reason+")")
	}
	for _, t := range r.Targets {
		if !t.Observed && t.Declared {
			actions = append(actions, targetLabel(t.Target)+" absent")
		}
		if t.NativeCheck != "" {
			actions = append(actions, t.NativeCheck)
		}
		if t.Parity != "" {
			actions = append(actions, t.Parity)
		}
		for _, h := range t.Hosts {
			key := targetLabel(*cmp.Or(h.Target, &t.Target))
			state := h.Admission
			if strings.HasPrefix(state, "refused: machine is off:") {
				state = "offline"
			} else if h.Qualification == "failed" {
				state = "qualification failed: inspect myce extension check"
			} else if !strings.HasPrefix(state, "refused") {
				if h.Freshness != "fresh" {
					state = h.Freshness + " inventory, " + state
				}
				if len(h.DeviceChecks) == 0 && h.Qualification != "not needed" {
					state += ", " + h.Qualification
				}
				if h.Prepared == "builds on first use" {
					state += ", build pending"
				}
			}
			for _, id := range slices.Sorted(maps.Keys(h.DeviceChecks)) {
				state += ", " + id + " " + h.DeviceChecks[id]
			}
			if h.Parity != "" {
				state += ", parity " + h.Parity
			}
			states[key] = append(states[key], state)
		}
	}
	var lines, missing []string
	for _, target := range slices.Sorted(maps.Keys(states)) {
		options := states[target]
		if len(options) == 0 {
			missing = append(missing, target)
			continue
		}
		slices.Sort(options)
		lines = append(lines, target+" "+strings.Join(slices.Compact(options), " | "))
	}
	if len(missing) > 0 {
		actions = append(actions, strings.Join(missing, ", ")+" uncovered: check lock, needs.platform and MYCE_DEVICE or add a variant if supported")
	}
	if len(r.FleetTargets) == 0 {
		actions = append(actions, "fleet coverage unavailable")
	}
	slices.Sort(actions)
	return strings.Join(append(lines, slices.Compact(actions)...), "\n  ")
}
