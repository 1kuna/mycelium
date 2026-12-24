package pour

import (
	"time"

	"mycelium/v7/contract"
)

// aim is where a waiting job expects to run, and when that opens.
type aim struct {
	r    *route
	devs []string
	at   time.Time // zero when nobody can say
}

// PreviewReplicas says what the last count jobs of s would meet if they were
// submitted now, by the same pass that would place them.
func (planner) PreviewReplicas(s contract.Snapshot, count int) []contract.ReplicaQuote {
	p := withoutTrials(&s)
	p.pour()
	p.giveWay()
	quotes := make([]contract.ReplicaQuote, count)
	for i := range quotes {
		j, q := p.jobs[s.Jobs[len(s.Jobs)-count+i].ID], &quotes[i]
		a := j.aim
		if q.Ready = j.start != nil; q.Ready {
			q.Reason = p.starting(j.start)
			a = aim{j.start.r, j.start.devs, p.now}
		} else {
			q.Reason = p.out.Reasons[j.v.ID]
		}
		if a.r == nil {
			continue
		}
		q.Machine, q.Devices, q.Variant, q.MissingBytes = a.r.m.v.ID, a.devs, a.r.vi, a.r.est.MissingBytes
		q.Service = a.r.service(a.devs, func(h *hold) bool { return h == j.start || !q.Ready && by(a.at)(h) })
		switch q.Reason.Code {
		case contract.ReasonProjectLimit, contract.ReasonReleasing: // when to look again, not when it opens
		default:
			if !a.at.IsZero() {
				us := a.at.Sub(p.now).Microseconds()
				q.WaitUS = &us
			}
		}
		if a.r.est.Setup != contract.Unknown {
			us := a.r.est.Setup.Microseconds()
			q.SetupUS = &us
		}
	}
	return quotes
}

// service is the measured time to serve on these cards beside what stays
// there once the work g marks is gone. A chat model is judged by that, not
// by how long it stays up.
func (r *route) service(devs []string, g gone) *contract.PlacementTime {
	table := r.j.v.PlacementCost
	if table == nil || table.Version != 1 && table.Version != 2 || !r.j.v.Replica || len(devs) > 1 {
		return nil
	}
	key := contract.PlacementTime{Variant: r.vi, Machine: r.m.v.ID, Inventory: r.m.v.Inventory.Fingerprint}
	for _, h := range r.m.holds {
		if g == nil || !g(h) {
			key.HostPeers++
		}
	}
	for _, c := range r.cards {
		if len(devs) == 1 && c.d.ID == devs[0] {
			key.Device, key.Fingerprint, key.DevicePeers = c.d.ID, c.d.Fingerprint, r.m.peers(c, g)
		}
	}
	for i, row := range table.Rows {
		if row.LowUS, row.HighUS = 0, 0; row == key {
			return &table.Rows[i]
		}
	}
	return nil
}
