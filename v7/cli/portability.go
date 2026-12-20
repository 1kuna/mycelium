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
	// Group identical rendered advice in first-entry order. Each entry
	// still gets an independent admission check and JSON report.
	type advice struct {
		text string
		code int
	}
	var order []advice
	labels := make(map[advice][]string)
	causes := make(map[advice]error)
	add := func(name, text string, cause error) {
		if cause != nil && !summary {
			failures = append(failures, fmt.Errorf("%s %s: %w", path, name, cause))
			return
		}
		key := advice{text: text}
		if cause != nil {
			key.code = exitCode(cause)
			causes[key] = cause
		}
		if len(labels[key]) == 0 {
			order = append(order, key)
		}
		labels[key] = append(labels[key], name)
	}
	// Preserve completed summaries if a later request fails.
	finish := func(requestErr error) error {
		for _, key := range order {
			label := strings.Join(labels[key], ", ")
			if cause := causes[key]; cause != nil {
				failures = append(failures, fmt.Errorf("%s %s: %w", path, label, cause))
			} else if _, err := fmt.Fprintf(s.out, "%s  %s\n", label, key.text); err != nil {
				return errors.Join(requestErr, err)
			}
		}
		if requestErr != nil {
			return requestErr
		}
		if !summary {
			if err := printJSON(s.out, reports); err != nil {
				return err
			}
		}
		return errors.Join(failures...)
	}
	for _, name := range names {
		body := base
		body.Coverage = true
		label := base.Extension
		project, extension := base.Project, base.Extension
		if label == "" {
			sub, err := author.Advice(ctx, path, name, nil)
			if err != nil {
				if ctx.Err() != nil {
					return finish(ctx.Err())
				}
				add(name, err.Error(), err)
				continue
			}
			if sub.Spec.AuthoringOrigin != "adapter" {
				return finish(errors.New("--adapter requires an adapter file"))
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
			var api *contract.APIError
			if all && errors.As(err, &api) && (api.Status == http.StatusBadRequest ||
				api.Status == http.StatusNotFound && api.Code == "extension_unknown") {
				add(label, err.Error(), err)
				continue
			}
			return finish(fmt.Errorf("%s: %w", label, err))
		}
		if extension != "" {
			rows, loaded := approvals[project]
			if project != "" && !loaded {
				if err := c.Call(ctx, http.MethodGet, "/api/parity?project="+url.QueryEscape(project), nil, &rows); err != nil {
					return finish(fmt.Errorf("%s: read parity: %w", label, err))
				}
				approvals[project] = rows
			}
			extensionName, _, _ := strings.Cut(extension, "@")
			showParity(&report, project, "extension:"+extensionName, rows)
		}
		if summary {
			add(label, portabilitySummary(report), nil)
		} else {
			reports[label] = report
		}
	}
	return finish(nil)
}

var plainProjectArg = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

// One wildcard variant can run on several concrete kinds. Approval follows
// the granted kind, independently of current availability and native checks.
func showParity(report *env.PortabilityReport, project, work string, rows []contract.ParityApproval) {
	kinds := contract.ApprovedKinds(rows, project, work)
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
			if target.ApprovedBy(kinds) {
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
			if strings.HasSuffix(state, " missing from this execution target's PATH") {
				actions = append(actions, "bundle the tool or provide it on PATH and keep needs.tools for host dependencies")
			}
			if strings.HasPrefix(state, "refused: machine is off:") {
				state = "offline"
			} else if h.Qualification == "failed" && !strings.HasPrefix(state, "refused") {
				state = "qualification failed: inspect myce extension check"
			} else if !strings.HasPrefix(state, "refused") {
				if h.Freshness != "fresh" {
					state = h.Freshness + " inventory, " + state
				}
				if len(h.DeviceChecks) == 0 && h.Qualification != "not needed" {
					state += ", " + h.Qualification
				}
				switch h.Prepared {
				case "builds on first use":
					state += ", build pending"
				case "prepares each attempt":
					state += ", " + h.Prepared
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
