package plan

import (
	"cmp"
	"maps"
	"slices"
	"time"

	"mycelium/v7/contract"
)

// Delivery replays first offers in grant order on one fresh machine report.
// Running includes existing offers (even lost replies), excluding only the
// unsent grants being replayed. No placement search or displacement occurs.
type Delivery struct {
	p *pass
	m *machine
}

func NewDelivery(now time.Time, policy contract.Policy, mv contract.MachineView, jobs []contract.JobView) *Delivery {
	p := newPass(&contract.Snapshot{Now: now, Policy: policy, Machines: []contract.MachineView{mv}, Jobs: jobs})
	return &Delivery{p, p.machines[0]}
}

// IncludePeer supplies the current placement evidence for a protected
// head sharing a project or group slot with this machine.
func (d *Delivery) IncludePeer(mv contract.MachineView) {
	d.p.byID[mv.ID] = d.p.newMachine(&mv)
}

// ReserveSlots accounts for a grant when only slot evidence is available.
func (d *Delivery) ReserveSlots(id string) {
	d.p.countRunning(d.p.jobs[id].v, 1)
}

// ReservePeer includes the physical cost of an earlier unsent grant
// when that worker also has a protected opening. Only its own check-in
// can revoke the grant, so charge it even if the peer's reading changed.
func (d *Delivery) ReservePeer(st contract.Start) {
	m, j := d.p.byID[st.Machine], d.p.jobs[st.Job]
	if m == nil || st.Variant < 0 || st.Variant >= len(j.v.Variants) {
		d.ReserveSlots(st.Job)
		return
	}
	r := grantRoute(m, j, &st)
	d.p.hold(r, st.Devices, &holder{}, true)
}

func grantRoute(m *machine, j *job, st *contract.Start) *route {
	v := j.v.Variants[st.Variant].ForInventory(m.v.Inventory)
	r := &route{m: m, j: j, v: &v, width: len(st.Devices), wholeDev: st.Whole,
		jobSlot: m.usesDarwinJobSlot(j, &v), grant: st, devices: st.Devices}
	r.sizeHost()
	r.host, r.cores = clampBytes(st.Expected["ram"]), st.Cores
	return r
}

// StageBlocker rechecks the selected job against current volume commitments
// at the point its builder would be delivered.
func (d *Delivery) StageBlocker(j contract.JobView, recipe string) string {
	m := d.m.v
	switch {
	case m.Sample.DiskStale:
		return "awaiting a fresh disk reading"
	case j.Refusals.Disk(m.ID).Lacks(m):
		return diskDeficit
	case j.Refusals.RAM(m.ID).Stands(m, d.p.now):
		return "waiting for RAM"
	}
	if hold := m.HoldReason(&j); hold != nil {
		return hold.Detail
	}
	var why string
	for _, variant := range j.Variants {
		v := variant.ForInventory(m.Inventory)
		if missing := v.MissingBeforeGrant(j.Ephemeral, m, m.Ready); missing == nil || missing.Key != recipe {
			continue
		}
		switch ruled := ruleOut(&j, &v, d.m); {
		case ruled != "":
			why = ruled
		case launchFailure(&j, m, v, d.p.now).Kind != "":
			why = "waiting to retry after a launch failure"
		case !d.m.volumes.fits(d.m.volumes.atLeast(setupDemand(&j, v, m, nil, 0), j.Refusals.Disk(m.ID).Missing(m)), false):
			why = diskDeficit
		default:
			return ""
		}
	}
	return cmp.Or(why, "the selected recipe is no longer needed on this worker")
}

// AdmitPreparation tests the same eligible openings on the worker report
// used for the builder offer, including starts admitted in this round.
func (d *Delivery) AdmitPreparation(ids []string, key string, disk uint64, replaces string) string {
	d.restoreOpenings(ids)
	defer func() { d.p.claims = nil }()
	return d.p.admitPreparation(d.m, key, disk, replaces, true)
}

// Check charges only feasible first offers. The queue withdraws a refused
// grant in the same transaction, leaving its room for the next grant.
// The deficit goes into job history. Keep free-form worker diagnostics
// out of that entry, including text retained from an earlier refusal.
func (d *Delivery) Check(st contract.Start) (deficit string, diskShort bool) {
	m, j := d.m, d.p.jobs[st.Job]
	if m.v.Holds.Blocking(j.v.Project, j.v.Class) != nil {
		return contract.ReasonMachineOff, false
	}
	r := grantRoute(m, j, &st)
	v := *r.v
	if launchFailure(j.v, m.v, v, d.p.now).Kind != "" {
		return contract.ReasonLaunchFailure, false
	}
	if why := ruleOut(j.v, &v, m); why != "" {
		return why, false
	}
	// A first offer can outlive a queue upgrade. Replan if its saved
	// reservation falls short, even when the hardware itself is big enough.
	var cardMinimum uint64
	if st.Cores < float64(v.MinCPUCores) || st.Expected["ram"] < r.minimumRAM() {
		return "grant below CPU or RAM minimum", false
	}
	if v.MinDeviceBytes > 0 && r.width > 0 {
		cardMinimum = 1 + (v.MinDeviceBytes-1)/uint64(r.width)
	}
	if j.v.Refusals.Disk(m.v.ID).Lacks(m.v) {
		return contract.CauseDiskHeadroom, true
	}
	if j.v.Refusals.RAM(m.v.ID).Stands(m.v, d.p.now) {
		return contract.CauseMemoryHeadroom, false
	}
	// Grants written before separate peaks were recorded still have
	// their declared minimum, even though Expected holds the whole card.
	if st.Whole && len(st.Devices) > 0 && len(st.WholePeaks) == 0 {
		_, peak := v.DeclaredMemory(m.v.Inventory.KindFor(v.Target).MemoryLayout)
		if need := max(peak, v.MinDeviceBytes); need > 0 {
			r.card = clampBytes(1 + (need-1)/uint64(r.width))
		}
	}
	r.loadFailedSets()
	if r.failedSet(st.Devices) {
		return contract.CauseQualificationFailed, false
	}
	lane, _ := m.v.Inventory.Lane(v.Target)
	for _, dev := range m.devices {
		if dev.off == "" && lane.DeviceFor(v, *dev.d, j.v.PinDevice) && slices.Contains(st.Devices, dev.d.ID) {
			reserved := st.Expected[dev.d.ID]
			if st.Whole && len(st.WholePeaks) != 0 {
				// Expected holds the entire card, but admission checks its peak.
				reserved = min(reserved, st.WholePeaks[dev.d.ID])
			}
			if dev.d.MemoryBytes < cardMinimum || !m.unified && reserved < cardMinimum {
				return "grant below device memory minimum", false
			}
			if r.width == 1 && j.v.FailedDevice(v, m.v.Ready, dev.d.ID) {
				return contract.CauseQualificationFailed, false
			}
			if d.p.s.Policy.DeviceHeld(m.v.ID, *dev.d, j.v, &v) {
				return contract.ReasonExtensionDeviceHold, false
			}
			r.cands = append(r.cands, dev)
		}
	}
	if lane.RAMPool != "" && st.Expected[lane.RAMPool] != st.Expected["ram"] || lane.ExclusiveGPU && r.width > 0 && !st.Whole {
		return "execution lane changed", false
	}
	d.restoreOpenings(st.AfterOpenings)
	deficit = d.p.admitStart(r)
	d.p.claims = nil
	return deficit, deficit == diskDeficit
}

// Resends already own their room. Recheck their pool readings without
// subtracting another copy of the grant or requiring a second free slot.
func (d *Delivery) ResendFits(expected map[string]uint64, whole bool, devices []string) bool {
	m := d.m
	if m.startHeld || m.released || m.pools["ram"] == nil || !m.heldCUDAFits(devices) {
		return false
	}
	for name := range expected {
		pl := m.pools[name]
		if pl == nil || pl.slack < 0 && !(whole && slices.Contains(devices, name)) {
			return false
		}
	}
	return true
}

const diskDeficit = "room in the storage reservation: the sweep evicts cache nobody is using"

// restoreOpenings rechecks the selected route, using the stored demand
// rather than learning a different peak between grant and first offer.
func (d *Delivery) restoreOpenings(ids []string) {
	for _, id := range ids {
		j := d.p.jobs[id]
		if j == nil || j.v.State != contract.StateQueued {
			continue
		}
		o := j.v.Opening
		if o == nil {
			continue
		}
		m := d.p.byID[o.Machine]
		if m == nil {
			d.tryOpening(&route{j: j}, o)
			continue
		}
		if o.Variant < 0 || o.Variant >= len(j.v.Variants) {
			continue
		}
		estimate := contract.Estimate{PeakHost: o.Expected["ram"], Cores: o.Cores, PeakCard: o.PeakCard, CardSource: o.CardSource}
		r := d.p.admit(*d.p.routeTemplate(j, o.Variant, m, &j.v.Variants[o.Variant], estimate))
		if !r.open() || r.prepare || r.missing != nil || r.width != len(o.Devices) || r.wholeDev != o.Whole ||
			r.cores != o.Cores || uint64(r.scratch) != o.Scratch || !maps.Equal(o.Expected, openingDemand(r, o.Devices)) {
			continue
		}
		d.tryOpening(pinnedRoute(r, o.Devices), o)
	}
}

func (d *Delivery) tryOpening(r *route, o *contract.Opening) {
	d.p.withOpenings(func() {
		if _, ok := d.p.fitsOpening(r, o.Releases); ok {
			d.p.claims = append(d.p.claims, &fence{head: r.j, r: r, opening: o})
		}
	})
}
