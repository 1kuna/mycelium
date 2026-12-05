package myce

import "time"

// Rank reclaim (MY-68). Within one tier, project weight orders new offers.
// When a higher-weight project's job has waited long enough for a host that
// lower-weight resumable work of the same tier holds, that work saves and
// moves through the ordinary priority-preemption path, the higher-ranked job
// takes the room it frees, and the moved job is placed again on any eligible
// host. Non-resumable work is never stopped: the demand waits for it to
// finish. Production, other tiers and owner pauses keep their own rules.
//
// The demand has waited long enough once it has waited at least what the
// move costs the victim (its measured save and cold setup time) and never
// less than one production start window, the queue's existing minimum useful
// retry opportunity. A reclaim therefore never takes more of the lower-ranked
// job's time than the higher-ranked job has already lost, and an ordinary
// handover between attempts finishes inside the window without a stop.
//
// A plan stops only same-tier resumable victims, and only as many as the
// room needs, counting what attempts already stopping for that demand will
// free. While one rank reclaim on a host is in flight (its victims stopping,
// its demand not yet started), no other demand starts another there: that
// room is already promised. A job paused in the same request never triggers
// one.
//
// Starvation guard: a job rank reclaim moved is not moved by rank reclaim
// again until its guard has passed since it was last offered: the queue-clock
// length of the attempt it lost (start acknowledgement to the move), at least
// rankReclaimMinRun and at most rankReclaimMaxGuard. The guard is stored on the
// job when it is moved and counts on the queue's clock from each offer or
// re-offer, so revoked offers, uncharged refusals, restarts and worker clock
// skew can't shorten it, and an offer that never starts can't hold it forever.
// Rank moves don't count toward production preemption's repeat-stop window.
//
// XPU attempts are never victims: their planned stops wait for the payload
// with no kill deadline (an XPU kernel has no provable safe point), so a
// reclaim there could hold the host's single in-flight reclaim forever.

// rankReclaimMinRun is the starvation guard's floor: at most two rank-reclaim
// interruptions an hour for any job. With the measured save and setup costs
// seen in the fleet (a few minutes), that keeps a moved job's loss to a small
// share of its time even under a sustained higher-weight backlog.
const rankReclaimMinRun = 30 * time.Minute

// rankReclaimMaxGuard caps the guard. Protecting a lower-ranked job for as
// long as a very long lost attempt would make a higher-ranked waiter wait that
// long too, against MY-70; two hours bounds that wait while still limiting a
// moved job to a few rank interruptions a day (orchestrator's call, #2660).
const rankReclaimMaxGuard = 2 * time.Hour
