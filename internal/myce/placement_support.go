package myce

import (
	"strings"
)

// withAction gives a hold a site-specific owner and next action, keeping the
// kind's reason and clear condition.
func withAction(h *Hold, owner, next string) *Hold {
	h.Owner, h.Next = owner, next
	return h
}

// Resolve findings already carry the field, reading side and remedy. Keep that
// evidence intact instead of replacing validation errors with a generic hold.
func ResolveFindingHold(findings []ResolveFinding) *Hold {
	var primary *ResolveFinding
	for i := range findings {
		f := &findings[i]
		if f.Field == "source" || strings.HasPrefix(f.Field, "run.command[") || strings.HasPrefix(f.Field, "args[") || f.Field == "allowed_machines" && strings.Contains(f.Problem, "host pin limits") {
			continue
		}
		primary = f
		break
	}
	if primary == nil {
		return nil
	}
	f := *primary
	owner := "consumer"
	if f.PathDiagnostic != nil && f.Side != "submitter" {
		owner = f.Side + " owner"
	}
	return withAction(newHold("unprepared", f.Problem), owner, f.Fix)
}

func (q *Queue) inventoryFresh(m *Machine) bool {
	return q.workerFresh(m, q.clock.Now())
}

func staleInventoryHold() *Hold {
	return withAction(newHold("unknown_observation", "inventory is missing or stale"), "queue owner", "restore fresh worker observations")
}
