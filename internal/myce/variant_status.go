package myce

import (
	"context"
	"fmt"
	"slices"
	"strings"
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
type VariantEligibility struct {
	Extension string          `json:"extension"`
	Digest    string          `json:"digest"`
	Variant   ExecutionTarget `json:"variant"`
	Host      string          `json:"host"`
	Device    string          `json:"device,omitempty"`
	Target    ExecutionTarget `json:"target"`
	Freshness string          `json:"freshness"`
	Qualified bool            `json:"qualified"`
	Eligible  bool            `json:"eligible"`
	Reasons   []string        `json:"reasons"`
}

func (r VariantEligibility) Summary() string {
	reason := "eligible now; selection still follows queue priority and least-valuable fit"
	if len(r.Reasons) > 0 {
		reason = strings.Join(r.Reasons, "; ")
	}
	return fmt.Sprintf("%s %s on %s device %s (%s): %s", r.Extension, targetLabel(r.Variant), r.Host, r.Device, targetLabel(r.Target), reason)
}

func (q *Queue) variantFreshness(m *Machine) string {
	if m.LastSeen.IsZero() {
		return "unknown"
	}
	now := q.clock.Now()
	if !q.workerFresh(m, now) {
		return "stale"
	}
	return "fresh"
}

// Only detached observations call this; it never hydrates bundles or does I/O.
// Started attempts expose their fixed assignment instead of hypothetical moves.
func (q *Queue) projectVariantEligibility(j *Job) {
	j.VariantEligibility, j.VariantAdvice = nil, nil
	if terminal(j.State) || j.Spec.ExtensionCheck != nil || !j.Spec.extensionJob() {
		return
	}
	scan := q.placementScan()
	for _, e := range j.Extensions {
		if len(e.Variants) == 0 {
			continue
		}
		copy := *j
		copy.Extensions = []Extension{e}
		for _, v := range e.Variants {
			for _, m := range scan.machines {
				r := VariantEligibility{Extension: safePortabilityID(e.Name) + "@" + safePortabilityID(e.Version), Digest: e.Digest, Variant: portabilityTarget(v.Target), Host: hostID(m), Device: m.Device, Target: portabilityTarget(machineTarget(m)), Freshness: q.variantFreshness(m), Reasons: []string{}}
				if v.Target != machineTarget(m) {
					r.Reasons = append(r.Reasons, "variant target does not match host target")
				} else {
					r.Qualified = qualifiedExtension(&copy, m) != nil
					if !r.Qualified {
						reason := "native qualification required for this exact digest, work, target, device, environment and fingerprint; prepare and check this variant"
						for _, report := range m.ExtensionReports {
							if report.Work == j.Spec.workType() && report.Digest == e.Digest && report.Platform == m.GPU {
								if why := extensionQualificationReason(e, report, m); why != "" {
									reason = why
								}
							}
						}
						r.Reasons = append(r.Reasons, reason)
					}
					if reason := q.variantParityReason(&copy, m); reason != "" {
						r.Reasons = append(r.Reasons, reason)
					}
					if r.Qualified {
						if j.State != "queued" {
							r.Reasons = append(r.Reasons, "attempt already assigned; placement alternatives are evaluated after requeue")
						} else if r.Freshness == "fresh" && len(r.Reasons) == 0 {
							if wait := q.plannerTargetWait(&copy, m, scan); wait.Kind != "" {
								reason := string(wait.Kind)
								// Disk detail is a queue-generated measurement.
								if wait.Code == "disk_headroom" && wait.Detail != "" {
									reason = wait.Detail
								}
								r.Reasons = append(r.Reasons, reason)
							}
						}
					}
				}
				if r.Freshness != "fresh" {
					r.Reasons = append(r.Reasons, "host inventory "+r.Freshness+"; current eligibility unknown")
				}
				r.Reasons = slices.Compact(r.Reasons)
				r.Eligible = len(r.Reasons) == 0
				j.VariantEligibility = append(j.VariantEligibility, r)
			}
		}
	}
	slices.SortFunc(j.VariantEligibility, func(a, b VariantEligibility) int {
		return strings.Compare(a.Extension+targetLabel(a.Variant)+a.Host+"/"+a.Device, b.Extension+targetLabel(b.Variant)+b.Host+"/"+b.Device)
	})
}
