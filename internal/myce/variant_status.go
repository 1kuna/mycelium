package myce

import (
	"context"
	"slices"
)

const variantParityAction = "MY-19 production parity approval required: compare this variant's outputs with the reference within the project's accuracy criteria in a check or experiment on a machine of this kind, then approve the kind with myce parity add --project PROJECT --work WORK --evidence JOB_ID; native qualification alone is not cross-variant parity"

// The hold kind for production outside the project's approved machine kinds.
// Previous releases called it production_parity_hosts.
const productionParityHostHold = "production_parity_kind"

// Existing portability projection supplies registration warnings; registering
// an implementation neither executes it nor proves hard requirements/parity.
type ExtensionRegistration struct {
	OK       bool     `json:"ok"`
	Warnings []string `json:"warnings,omitempty"`
}

func portabilityWarnings(report PortabilityReport) []string {
	warnings := []string{}
	for _, row := range report.Targets {
		if !row.Observed || row.Runtime != "supported" {
			continue
		}
		fresh := slices.ContainsFunc(row.Hosts, func(h PortabilityHost) bool { return h.Freshness == "fresh" })
		if !fresh {
			continue
		}
		if !row.Declared {
			warnings = append(warnings, "Missing variant for observed "+targetLabel(row.Target)+". Investigate an explicit implementation with its own resources, lock/environment and native check; run myce portability for per-target actions. Preserve genuine requirement_reasons and obtain owner-accepted MY-19 parity before production.")
		} else if slices.ContainsFunc(row.Hosts, func(h PortabilityHost) bool { return h.Freshness == "fresh" && h.Qualification != "qualified" }) {
			warnings = append(warnings, "Declared "+targetLabel(row.Target)+" coverage still needs exact native qualification on unqualified hosts; declaration or environment preparation alone does not qualify it.")
		}
	}
	if report.Inventory != "fresh" {
		warnings = append(warnings, "Inventory coverage is "+report.Inventory+"; unavailable or stale inventory cannot establish complete portability. Run myce portability again after fresh inventory arrives.")
	}
	return warnings
}

func (q *Queue) extensionRegistrationWarnings(e Extension, contexts ...context.Context) []string {
	report, err := q.Portability(PortabilityRequest{Extension: extensionKey(e)}, contexts...)
	if err != nil {
		return []string{"Live portability coverage unknown; run myce portability --extension NAME@VERSION after repairing inventory or frozen inputs. Registration remains accepted."}
	}
	return portabilityWarnings(report)
}

// Registration metadata is server-owned and frozen with accepted jobs. Older
// registrations retain their admission contract subject to live owner policy.
func (q *Queue) variantParityReason(j *Job, m *Machine) string {
	if q.commandDiscoveryProduction(j) {
		return commandDiscoveryParityAction
	}
	if j.Spec.ExtensionCheck != nil {
		return ""
	}
	production := j.Spec.Priority == "production" || jobClass(j.Spec) == "production"
	if q.parityHostListHolds(j, m) {
		return productionParityHostHold + ": held: " + targetLabel(jobTargetOn(j, m)) + " is not a machine kind the project approved for production; " + variantParityAction
	}
	approved, _ := q.parityApproved(j, m)
	reason := ""
	for _, e := range j.Extensions {
		if !e.matchesTarget(m) || (j.State == "running" || j.State == "stopping") && j.Extension != nil && j.Extension.Digest != e.Digest {
			continue
		}
		copy := *j
		copy.Extensions = []Extension{e}
		if qualifiedExtension(&copy, m) == nil {
			continue
		}
		measured, failure := variantQuality(e, j.Spec, m)
		if failure != "" {
			reason = failure
			continue
		}
		if production && !measured && !approved && (e.ProductionParityRequired || e.hasQuality(j.Spec.workType())) {
			reason = "quality measurements unknown; " + variantParityAction
			continue
		}
		return ""
	}
	return reason
}

func jobHasVariants(j *Job) bool {
	for _, e := range j.Extensions {
		if len(e.Variants) > 0 {
			return true
		}
	}
	return false
}

// The owner's production parity host list excludes this host. Placement and
// the wait both read this one decision.
func (q *Queue) parityHostListHolds(j *Job, m *Machine) bool {
	production := j.Spec.Priority == "production" || jobClass(j.Spec) == "production"
	return !q.commandDiscoveryProduction(j) && j.Spec.ExtensionCheck == nil && production && !q.productionParityAllowed(j, m)
}

// variantParityHold is the per-target parity check: the owner's host list
// holds, or the variant needs reference-output parity.
func (q *Queue) variantParityHold(j *Job, m *Machine) *Hold {
	why := q.variantParityReason(j, m)
	if why == "" {
		return nil
	}
	if q.parityHostListHolds(j, m) {
		return newHold(productionParityHostHold, why)
	}
	return newHold("production_parity", why)
}

// Diagnostic rows describe frozen variants against live host/device targets.
// Eligible means currently admissible, not selected, reserved or ranked first.
