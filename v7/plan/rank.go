package plan

import (
	"cmp"
	"time"

	"mycelium/v7/contract"
)

// rankKey is the hard rank order (spec §2.4 item 1, MY-68, MY-70): tier,
// then project weight, then fair share (the project furthest below its share
// of recent use: least decayed use first among equal weights), then within
// the project later stages of started pipelines, explicit front, deadline,
// age, and the ID.
type rankKey struct {
	tier     int
	weight   float64
	usage    float64
	project  string
	stage    int
	front    int
	deadline *time.Time
	queued   time.Time
	id       string
}

func (a rankKey) compare(b rankKey) int {
	return cmp.Or(cmp.Compare(a.tier, b.tier), cmp.Compare(b.weight, a.weight), cmp.Compare(a.usage, b.usage),
		compareStrings(a.project, b.project), cmp.Compare(b.stage, a.stage), cmp.Compare(b.front, a.front),
		compareDeadlines(a.deadline, b.deadline), a.queued.Compare(b.queued), compareStrings(a.id, b.id))
}

// compareDeadlines puts a deadline before none, and earlier before later.
func compareDeadlines(a, b *time.Time) int {
	switch {
	case a != nil && b != nil:
		return a.Compare(*b)
	case a != nil:
		return -1
	case b != nil:
		return 1
	}
	return 0
}

func (p *pass) rankOf(jv *contract.JobView) rankKey {
	return rankKey{tier: p.s.Policy.Tier(jv.Project, jv.Class), weight: p.weight(jv.Project), usage: p.s.Usage[jv.Project],
		project: jv.Project, stage: jv.Stage, front: jv.Front, deadline: jv.Deadline, queued: jv.Queued, id: jv.ID}
}

func (p *pass) weight(project string) float64 {
	if w := p.s.Policy.Weights[project]; w > 0 {
		return w
	}
	return 1
}

// below is MY-70's "lower-ranked" for moves: a lower tier, or the same tier
// and a lower project weight. Fair share and age never move running work.
func below(a, b rankKey) bool {
	return a.tier > b.tier || a.tier == b.tier && a.weight < b.weight
}

// reasonText holds each code's clearing condition and the owner's next
// action. Codes and owners are fixed by the contract.
var reasonText = map[string][2]string{
	contract.ReasonStarting:           {"the worker reports the attempt started", "nothing: Mycelium launches it"},
	contract.ReasonWaitingForRoom:     {"its room frees at its earliest start", "nothing: its fence holds the room"},
	contract.ReasonBehindHigher:       {"the higher-ranked job ahead of it starts", "nothing: it follows in rank order"},
	contract.ReasonFasterElsewhere:    {"the faster route opens", "nothing: the faster route is expected to finish it first"},
	contract.ReasonPreparing:          {"its staging, environment build and check finish", "nothing: Mycelium prepares it"},
	contract.ReasonReleasing:          {"the stopped attempts release exactly", "nothing: Mycelium waits for exact release"},
	contract.ReasonMachineSilent:      {"the machine checks in again or is declared lost", "nothing: Mycelium requeues after the loss allowance"},
	contract.ReasonMemoryReading:      {"the worker reports a current memory reading", "wait for the next memory reading"},
	contract.ReasonRetrying:           {"the next plan pass places it", "nothing"},
	contract.ReasonUpstream:           {"its producer's result is accepted", "nothing: it starts when the producer is accepted"},
	contract.ReasonCantRunAnywhere:    {"a machine that meets every requirement joins, or the job's needs change", "add a variant or relax a requirement"},
	contract.ReasonMachineOff:         {"the operator turns the machine or device back on", "myce host on"},
	contract.ReasonCustodyUnconfirmed: {"the previous reservations are verified released", "operator verifies exact release with the worker that held custody"},
	contract.ReasonDarwinRepair:       {"the worker reports a usable plain macOS job account", "wait for automatic account repair"},
	contract.ReasonDarwinJobCleanup:   {"the worker reports a usable plain macOS job account", "check the worker log for account repair errors"},
	contract.ReasonOwnerBusy:          {"the owner lends the machine or the owner's use falls", "switch lending on, or wait for the owner"},
	contract.ReasonProjectLimit:       {"a running job of the project finishes", "raise the project's limit in the policy, or wait"},
}

// reason builds a contract reason. by is required for Mycelium codes; a
// non-Mycelium code ignores it.
func (p *pass) reason(code, machine string, by *time.Time, detail string) contract.Reason {
	owner, _ := contract.ReasonOwner(code)
	t := reasonText[code]
	r := contract.Reason{Code: code, Owner: owner, Clears: t[0], Next: t[1], Machine: machine, Detail: detail}
	if owner == contract.OwnerMycelium {
		b := *by
		if b.Before(p.now) {
			b = p.now
		}
		r.By = &b
	}
	if code == contract.ReasonMachineOff && machine != "" {
		r.Next = "myce host on " + machine
	}
	return r
}

// nearness orders per-machine reasons by how near the job is to starting
// there: Mycelium's own waits by their bound, then the machine owner's, then
// the operator's.
func nearness(r contract.Reason) (int, time.Time) {
	switch r.Owner {
	case contract.OwnerMycelium:
		return 0, *r.By
	}
	if r.Code == contract.ReasonOwnerBusy {
		return 1, time.Time{}
	}
	return 2, time.Time{}
}

func nearer(a, b contract.Reason) bool {
	ra, ta := nearness(a)
	rb, tb := nearness(b)
	return cmp.Or(cmp.Compare(ra, rb), ta.Compare(tb), compareStrings(a.Machine, b.Machine)) < 0
}
