package myce

import (
	"cmp"
	"slices"
	"time"
)

type HostMemoryLedger struct {
	CapturedAt     time.Time         `json:"captured_at"`
	ObservedAt     time.Time         `json:"observed_at"`
	AvailableKnown bool              `json:"available_known"`
	AvailableGB    float64           `json:"available_gb"`
	PhysicalGB     float64           `json:"physical_gb,omitempty"`
	RawAvailableGB *float64          `json:"raw_available_gb,omitempty"`
	MarginGB       float64           `json:"margin_gb,omitempty"`
	CapacityGB     float64           `json:"capacity_gb"`
	AllowanceGB    float64           `json:"allowance_gb"`
	ReservedGB     float64           `json:"reserved_gb"`
	GrowthGB       float64           `json:"growth_gb"`
	OwnersHoldGB   float64           `json:"owners_hold_gb,omitempty"`
	OwnersPeakGB   float64           `json:"owners_peak_gb,omitempty"`
	OwnersWindow   *RAMOwnersStatus  `json:"owners_window,omitempty"`
	SignedRoomGB   float64           `json:"signed_room_gb"`
	DebtGB         float64           `json:"debt_gb"`
	FreeGB         float64           `json:"free_gb"`
	Owners         []HostMemoryOwner `json:"owners"`
}

type HostMemoryOwner struct {
	Kind         string     `json:"kind"`
	Execution    *Execution `json:"execution,omitempty"`
	Machine      string     `json:"machine"`
	Session      string     `json:"session"`
	Model        string     `json:"model,omitempty"`
	ModelAttempt string     `json:"model_attempt,omitempty"`
	State        string     `json:"state,omitempty"`
	ChargeGB     float64    `json:"charge_gb"`
	GrowthGB     float64    `json:"growth_gb"`
}

// Canonical owner enumeration for refreshHostMemory. A current exact attempt
// covers its nominal release receipt once; orphan custody remains fully charged.
func (q *Queue) hostMemoryLedger(m *Machine) *HostMemoryLedger {
	l := &HostMemoryLedger{CapturedAt: q.clock.Now(), Owners: []HostMemoryOwner{}}
	add := func(o HostMemoryOwner) {
		l.ReservedGB += o.ChargeGB
		l.GrowthGB += o.GrowthGB
		l.Owners = append(l.Owners, o)
	}
	for _, j := range q.liveJobs() {
		owner := q.planningAllocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices)
		if !j.ReleaseConfirmed && owner != nil && hostID(owner) == hostID(m) && (j.State == "running" || j.State == "stopping") {
			charge, growth := q.hostJobChargeGrowth(j)
			add(HostMemoryOwner{Kind: "attempt", Execution: &Execution{ID: j.ID, Attempt: j.Attempt}, Machine: j.Machine, Session: j.Session, State: j.State, ChargeGB: charge, GrowthGB: growth})
		}
	}
	for _, r := range q.s.HostReleases {
		if r.Host != hostID(m) {
			continue
		}
		j := q.s.Jobs[r.Job]
		if j != nil && j.Machine == r.Machine && j.Session == r.Session && j.Attempt == r.Attempt && batchReservesCapacity(j) {
			continue
		}
		add(HostMemoryOwner{Kind: "release", Execution: &Execution{ID: r.Job, Attempt: r.Attempt}, Machine: r.Machine, Session: r.Session, State: "release_pending", ChargeGB: r.HostChargeGB, GrowthGB: r.HostChargeGB})
	}
	slices.SortFunc(l.Owners, func(a, b HostMemoryOwner) int {
		x, y := Execution{}, Execution{}
		if a.Execution != nil {
			x = *a.Execution
		}
		if b.Execution != nil {
			y = *b.Execution
		}
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Machine, b.Machine), cmp.Compare(a.Session, b.Session), cmp.Compare(x.ID, y.ID), cmp.Compare(x.Attempt, y.Attempt), cmp.Compare(a.Model, b.Model), cmp.Compare(a.ModelAttempt, b.ModelAttempt))
	})
	return l
}

// The last started copy retains the yield cause through requeue and restart.
// An unstarted launch refusal must not erase it; a later actual execution does.
