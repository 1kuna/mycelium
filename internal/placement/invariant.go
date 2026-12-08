package placement

import (
	"cmp"
	"maps"
	"slices"
	"time"
)

// Nothing waits without an owner: every waiting job has one reason with a
// code, an owner and a clearing condition, and a Mycelium-owned reason also
// carries By, the time it should have cleared. A job "can't run anywhere"
// only when every machine rules it out.

// The rules a wait can break.
const (
	RuleUnowned   = "unowned"            // No owner or no clearing condition.
	RuleUnbounded = "unbounded"          // Mycelium owns it and nothing it measured bounds it.
	RuleOverdue   = "overdue"            // Mycelium owns it and its By has passed.
	RuleScope     = "can't run anywhere" // "Can't run anywhere" while some machine doesn't rule it out.
)

type kindOwner struct {
	owner        Owner
	clears, next string
}

// kindOwners is who holds each kind of wait, what ends it and the owner's
// one action, for a reason whose producer doesn't name its own.
var kindOwners = map[Wait]kindOwner{
	StartingSoon:    {OwnerMycelium, "the room being freed for it is released", "wait"},
	WaitingForRoom:  {OwnerMycelium, "the room it needs is free", "wait"},
	Preparing:       {OwnerMycelium, "its environment is prepared", "wait"},
	WaitingUpstream: {OwnerUpstream, "the upstream job publishes verified output", "check the upstream job"},
	PausedByYou:     {OwnerYou, "the pause expires or is lifted", "resume the job"},
	NeedsYou:        {OwnerYou, "the job is fixed and resubmitted", "fix the job and resubmit it"},
	NeedsOwner:      {OwnerOperator, "the machine or card is back on", "turn the machine or card back on"},
	CannotRun:       {OwnerYou, "its needs change, or a machine that can run it joins", "change what the job needs, or add a machine that can run it"},
}

// Next is the owner's one action for the reason's kind.
func (r Reason) Next() string { return kindOwners[r.Kind].next }

// Owned is the reason with its kind's owner and clearing condition wherever
// its producer named none.
func (r Reason) Owned() Reason {
	if r.Kind == "" {
		return r
	}
	o := kindOwners[r.Kind]
	r.Owner, r.Clears = cmp.Or(r.Owner, o.owner), cmp.Or(r.Clears, o.clears)
	return r
}

// Broken is the rule the wait breaks at now, or "" when it is legitimate:
// another owner holds it, or Mycelium does and its By hasn't passed.
func (r Reason) Broken(now time.Time) string {
	switch {
	case r.Owner == "" || r.Clears == "":
		return RuleUnowned
	case r.Owner != OwnerMycelium:
		return ""
	case r.By.IsZero():
		return RuleUnbounded
	case now.After(r.By):
		return RuleOverdue
	}
	return ""
}

// Defect is one waiting job whose reason breaks a rule.
type Defect struct {
	Job, Machine, Code, Rule string
}

// Check is every waiting job in the plan that breaks a rule at now, in job
// order.
func Check(plan Plan, now time.Time) []Defect {
	var out []Defect
	for _, id := range slices.Sorted(maps.Keys(plan.Waiting)) {
		r := plan.Waiting[id]
		if rule := r.Broken(now); rule != "" {
			out = append(out, Defect{id, r.Machine, r.Code, rule})
		}
		if r.Kind == CannotRun && slices.ContainsFunc(slices.Collect(maps.Values(plan.Here[id])), func(h Reason) bool { return !h.Rules() }) {
			out = append(out, Defect{id, r.Machine, r.Code, RuleScope})
		}
	}
	return out
}

// own names every reason's owner in the plan.
func (p *Plan) own() {
	for id, r := range p.Waiting {
		p.Waiting[id] = r.Owned()
	}
	for _, here := range p.Here {
		for m, r := range here {
			here[m] = r.Owned()
		}
	}
}

// releasedBy is when the work stopping on the room has released it: the
// latest stop deadline there, a stop this pass issued ending its grace from
// now. Zero when nothing there is stopping.
func (r *room) releasedBy(now time.Time) time.Time {
	var by time.Time
	for _, h := range r.holders {
		if h.stopping {
			by = maxTime(by, cmp.Or(h.stopAt, now.Add(stopGrace)))
		}
	}
	return by
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
