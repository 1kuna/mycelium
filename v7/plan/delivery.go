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

// ReserveSlots accounts for an earlier unsent grant on another machine.
// Only concurrency limits span machines.
func (d *Delivery) ReserveSlots(id string) {
	d.p.countRunning(d.p.jobs[id].v, 1)
}

// ReservePreparation inserts the still-eligible recipe at its original
// position among first offers. Earlier grants and explicit holds win.
func (d *Delivery) ReservePreparation(key string) {
	m := d.m
	if (m.preparationHeld || m.setupFree > 0) && (m.v.BuildRAM > 0 || m.builderRoom()) {
		m.reservePreparation(key)
	}
}

// Check charges only feasible first offers. The queue withdraws a refused
// grant in the same transaction, leaving its room for the next grant.
func (d *Delivery) Check(st contract.Start) (deficit string, diskShort bool) {
	m, j := d.m, d.p.jobs[st.Job]
	v := j.v.Variants[st.Variant].ForInventory(m.v.Inventory)
	if why := ruleOut(j.v, &v, m); why != "" {
		return why, false
	}
	r := &route{m: m, j: j, v: &v, width: len(st.Devices), wholeDev: st.Whole,
		jobSlot: m.usesDarwinJobSlot(j, &v), grant: &st}
	r.devices = st.Devices
	r.sizeHost()
	r.host, r.cores = clampBytes(st.Expected["ram"]), st.Cores
	if m.block == nil && m.disk < r.scratch {
		return diskDeficit, true
	}
	// Grants written before separate peaks were recorded still have
	// their declared minimum, even though Expected holds the whole card.
	if st.Whole && len(st.Devices) > 0 && len(st.WholePeaks) == 0 {
		_, peak := v.DeclaredMemory(m.v.Inventory.KindFor(v.Target).MemoryLayout)
		if need := max(peak, v.MinDeviceBytes); need > 0 {
			r.card = clampBytes(1 + (need-1)/uint64(r.width))
		}
	}
	lane, _ := m.v.Inventory.Lane(v.Target)
	for _, dev := range m.devices {
		if dev.off == "" && lane.DeviceFor(v, *dev.d, j.v.PinDevice) && slices.Contains(st.Devices, dev.d.ID) {
			r.cands = append(r.cands, dev)
		}
	}
	switch limit := d.p.limit(j); {
	case m.block != nil:
		deficit = cmp.Or(m.block.Detail, m.block.Code)
	case lane.RAMPool != "" && st.Expected[lane.RAMPool] != st.Expected["ram"], lane.ExclusiveGPU && r.width > 0 && !st.Whole:
		deficit = "execution lane changed"
	case m.setupFree <= 0:
		deficit = "waiting for a setup permit"
	case limit != "":
		deficit = limit
	default:
		if _, ok := m.fit(r, nil); !ok {
			deficit = short(r)
		}
	}
	if deficit == "" && len(st.AfterOpenings) > 0 {
		d.restoreOpenings(st.AfterOpenings)
		if f := d.p.checkFences(r, d.p.now).refused; f != nil {
			deficit = "behind " + f.head.v.ID
		}
		d.p.claims = nil
	}
	if deficit == "" {
		m.setupFree--
		d.p.hold(r, st.Devices, &holder{})
	}
	return deficit, false
}

// Resends already own their room. Recheck their pool readings without
// subtracting another copy of the grant or requiring a second free slot.
func (d *Delivery) ResendFits(expected map[string]uint64, whole bool, devices []string) bool {
	m := d.m
	if m.startHeld || m.released || m.pools["ram"] == nil {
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

const diskDeficit = "disk above the floor: the sweep frees rebuildable entries"

// restoreOpenings rechecks the selected route, using the stored demand
// rather than learning a different peak between grant and first offer.
func (d *Delivery) restoreOpenings(ids []string) {
	for _, id := range ids {
		j := d.p.jobs[id]
		if j == nil || j.v.State != contract.StateQueued {
			continue
		}
		o := j.v.Opening
		if o == nil || o.Machine != d.m.v.ID || o.Variant < 0 || o.Variant >= len(j.v.Variants) {
			continue
		}
		estimate := contract.Estimate{PeakHost: o.Expected["ram"], Cores: o.Cores, PeakCard: o.PeakCard, CardSource: o.CardSource}
		r := d.p.eligibleRoute(j, o.Variant, d.m, &j.v.Variants[o.Variant], estimate)
		if !r.open() || r.prepare || r.missing != nil || r.width != len(o.Devices) || r.wholeDev != o.Whole ||
			r.cores != o.Cores || uint64(r.scratch) != o.Scratch || !maps.Equal(o.Expected, openingDemand(r, o.Devices)) {
			continue
		}
		fixed := pinnedRoute(r, o.Devices)
		d.p.withOpenings(func() {
			if _, ok := d.p.fitsOpening(fixed, o.Releases); ok {
				d.p.claims = append(d.p.claims, &fence{head: j, r: fixed, opening: o})
			}
		})
	}
}
