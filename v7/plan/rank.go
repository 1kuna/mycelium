package plan

import (
	"cmp"
	"time"

	"mycelium/v7/contract"
)

// Only the class band and job priority can interrupt another job.
// Fair share and the remaining tie breakers order admissions.
type rankKey struct {
	tier     int
	usage    float64
	project  string
	stage    int
	deadline *time.Time
	queued   time.Time
	id       string
}

func (a rankKey) compare(b rankKey) int {
	return cmp.Or(cmp.Compare(a.tier, b.tier), cmp.Compare(a.usage, b.usage),
		compareStrings(a.project, b.project), cmp.Compare(b.stage, a.stage),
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
	return rankKey{tier: contract.BuildTier(jv.Spare && jv.Running == nil, jv.Class, jv.Priority), usage: p.s.Usage[jv.Project],
		project: jv.Project, stage: jv.Stage, deadline: jv.Deadline, queued: jv.Queued, id: jv.ID}
}

// reasonText holds each code's clearing condition and the owner's next
// action. Codes and owners are fixed by the contract.
var reasonText = map[string][2]string{
	contract.ReasonStarting:            {"the worker reports the attempt started", "nothing: Mycelium launches it"},
	contract.ReasonWaitingForRoom:      {"its room frees at its earliest start", "nothing: its fence holds the room"},
	contract.ReasonBehindHigher:        {"the higher-ranked job ahead of it starts", "nothing: it follows in rank order"},
	contract.ReasonFasterElsewhere:     {"the faster route opens", "nothing: the faster route is expected to finish it first"},
	contract.ReasonPreparing:           {"its staging, environment build and check finish", "nothing: Mycelium prepares it"},
	contract.ReasonReleasing:           {"the stopped attempts release exactly", "nothing: Mycelium waits for exact release"},
	contract.ReasonMachineSilent:       {"the machine checks in again or is declared lost", "nothing: Mycelium requeues after the loss allowance"},
	contract.ReasonMemoryReading:       {"the worker reports a current memory reading", "wait for the next memory reading"},
	contract.ReasonRetrying:            {"the next plan pass places it", "nothing"},
	contract.ReasonUpstream:            {"its producer's result is accepted", "nothing: it starts when the producer is accepted"},
	contract.ReasonCantRunAnywhere:     {"a machine that meets every requirement joins, or the job's needs change", "add a variant or relax a requirement"},
	contract.ReasonExtensionDeviceHold: {"an eligible device becomes available or the operator clears the hold", "requalify the extension and remove its device hold with myce policy set"},
	contract.ReasonParityRequired:      {"the project approves an eligible execution kind", "compare outputs against the reference, then record the accepted kind with myce parity add"},
	contract.ReasonMachineOff:          {"the operator turns the machine or device back on", "myce host on"},
	contract.ReasonCustodyUnconfirmed:  {"the previous reservations are verified released", "operator verifies exact release with the worker that held custody"},
	contract.ReasonDarwinRepair:        {"the worker reports a usable plain macOS job account", "wait for automatic account repair"},
	contract.ReasonDarwinJobCleanup:    {"the worker reports a usable plain macOS job account", "check the worker log for account repair errors"},
	contract.ReasonOwnerBusy:           {"the owner lends the machine or the owner's use falls", "switch lending on, or wait for the owner"},
	contract.ReasonLaunchFailure:       {"the worker reports a new session, release, or inventory fingerprint", "inspect the worker logs and restart the worker after repairing the launch fault"},
	contract.ReasonProjectLimit:        {"a running job of the project finishes", "raise the project's limit in the policy, or wait"},
}

func baseReason(code, machine, detail string) contract.Reason {
	owner, _ := contract.ReasonOwner(code)
	t := reasonText[code]
	return contract.Reason{Code: code, Owner: owner, Clears: t[0], Next: t[1], Machine: machine, Detail: detail}
}

// reason builds a contract reason. by is required for Mycelium codes; a
// non-Mycelium code ignores it.
func (p *pass) reason(code, machine string, by *time.Time, detail string) contract.Reason {
	r := baseReason(code, machine, detail)
	if r.Owner == contract.OwnerMycelium {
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
	if r.Owner == contract.OwnerMycelium {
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
