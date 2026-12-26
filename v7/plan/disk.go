package plan

import (
	"maps"

	"slices"

	"mycelium/v7/contract"
)

// State and cache can be two roots of one allocation pool. Each room
// carries the actual pending writes plus the unmaterialized portion of
// every active grant. Probes copy the room and share immutable maps.
type diskRoom struct {
	state, cache string
	space        map[string]volume
	cached       map[string]bool
	shared       map[string]uint64
	private      map[contract.AttemptRef]uint64
}

type volume struct {
	free, limit, committed uint64
	below                  bool

	// kept is what this pass wants kept for waiting production, which its
	// worker does while production can still have that much (reach).
	kept, reach uint64

	landing uint64 // the part of committed that other work was granted but hasn't reserved yet
}

// lacks says whether n more bytes don't fit now, beside the room kept for
// production if they are for other work.
func (v volume) lacks(n uint64, spare bool) bool {
	need := contract.AddBytes(v.committed, n)
	if all := contract.AddBytes(v.committed, v.kept); spare && n > 0 && v.reach >= all {
		need = contract.AddBytes(all, n)
	}
	return v.below || need > v.free
}

type diskDemand struct {
	state, cache uint64
	inputs       map[string]uint64 // immutable setup manifest
	shared       map[string]uint64 // route-specific recipes and preparation
	spare        bool              // a start or build that is not for production
}

// eachShared visits the union with the maximum size for a shared key.
func (d diskDemand) eachShared(visit func(string, uint64)) {
	for key, size := range d.inputs {
		visit(key, max(size, d.shared[key]))
	}
	for key, size := range d.shared {
		if _, common := d.inputs[key]; !common {
			visit(key, size)
		}
	}
}

func newDiskRoom(m *contract.MachineView) diskRoom {
	var d diskRoom
	for _, v := range m.Sample.Disk {
		if v.StateRoot {
			d.state = v.ID
		}
		if v.CacheRoot {
			d.cache = v.ID
		}
	}
	if d.state == "" && d.cache == "" {
		return d
	}
	d.space = map[string]volume{}
	d.cached = map[string]bool{}
	d.shared = map[string]uint64{}
	d.private = map[contract.AttemptRef]uint64{}
	for _, v := range m.Sample.Disk {
		room := volume{free: v.RoomBytes, limit: v.LentBytes, below: v.WritesUnpaired}
		for _, row := range v.Writes {
			room.committed = contract.AddBytes(room.committed, row.Remaining)
			if row.Content != "" && v.ID == d.cache {
				d.shared[row.Content] = contract.AddBytes(d.shared[row.Content], row.Peak)
			} else if row.Content == "" && row.Owner.Job != "" && v.ID == d.state {
				d.private[row.Owner] = contract.AddBytes(d.private[row.Owner], row.Peak)
			}
		}
		d.space[v.ID] = room
	}
	for _, key := range m.Cached {
		d.cached[key] = true
	}
	for _, key := range m.Ready {
		d.cached["env/"+key] = true
	}
	pending := diskDemand{}
	for key, bytes := range m.Preparing {
		pending.share("env/"+key, bytes)
	}
	if pending.shared != nil {
		d = d.charge(pending)
	}
	return d
}

func (d *diskDemand) share(key string, size uint64) {
	if size == 0 {
		return
	}
	if d.shared == nil {
		d.shared = map[string]uint64{}
	}
	d.shared[key] = max(d.shared[key], size)
}

func setupDemand(j *contract.JobView, v contract.Variant, m *contract.MachineView, a *contract.RunningAttempt, private uint64) diskDemand {
	d := j.PrivateDisk
	growth := d.Writes(v)
	if a != nil && !a.Launching {
		return diskDemand{state: growth - min(private, growth)}
	}
	demand := diskDemand{spare: j.Class != "production"}
	privateInputs := j.Ephemeral || !m.Inventory.RetainsData(0)
	if j.SetupDisk == nil {
		demand.state = d.InputBytes
	} else {
		demand.state = j.SetupDisk.Copies
		if privateInputs {
			demand.state = contract.AddBytes(demand.state, j.SetupDisk.UnkeyedCache)
			for _, size := range j.SetupDisk.Cache {
				demand.state = contract.AddBytes(demand.state, size)
			}
		} else {
			demand.cache, demand.inputs = j.SetupDisk.UnkeyedCache, j.SetupDisk.Cache
		}
	}
	addRecipe := func(r *contract.EnvironmentRecipe) {
		if r == nil {
			return
		}
		size := r.BuildDisk(m.BuildStaging)
		if !v.ReusesRecipe(r, j.Ephemeral, m) {
			demand.state = contract.AddBytes(demand.state, size)
		} else if !slices.Contains(m.Ready, r.Key) {
			demand.share("env/"+r.Key, size)
		}
	}
	addRecipe(v.Environment)
	for i := range v.SidecarEnvironments {
		addRecipe(&v.SidecarEnvironments[i])
	}
	demand.state = contract.AddBytes(demand.state, growth)
	demand.state -= min(private, demand.state)
	return demand
}

// additional returns the incremental charge on one physical volume.
func (d diskRoom) additional(w diskDemand, id string) uint64 {
	var n uint64
	if id == d.state {
		n = w.state
	}
	if id == d.cache {
		n = contract.AddBytes(n, w.cache)
		w.eachShared(func(key string, size uint64) {
			if !d.cached[key] {
				n = contract.AddBytes(n, size-min(size, d.shared[key]))
			}
		})
	}
	return n
}

// atLeast raises w to the room a refused write turned out to need.
func (d diskRoom) atLeast(w diskDemand, need map[string]uint64) diskDemand {
	for id, bytes := range need {
		more := bytes - min(bytes, d.additional(w, id))
		if id == d.state {
			w.state = contract.AddBytes(w.state, more)
		} else if id == d.cache {
			w.cache = contract.AddBytes(w.cache, more)
		}
	}
	return w
}

func (d diskRoom) fits(w diskDemand, ceiling bool) bool {
	if d.state == "" || d.cache == "" {
		return ceiling
	}
	for id, v := range d.space {
		n := d.additional(w, id)
		if ceiling {
			if n > v.limit {
				return false
			}
		} else if v.lacks(n, w.spare) {
			return false
		}
	}
	return true
}

func (d diskRoom) charge(w diskDemand) diskRoom {
	d.space = maps.Clone(d.space)
	for id, v := range d.space {
		n := d.additional(w, id)
		v.committed = contract.AddBytes(v.committed, n)
		if w.spare {
			v.landing = contract.AddBytes(v.landing, n)
		}
		d.space[id] = v
	}
	if len(w.shared)+len(w.inputs) > 0 {
		d.shared = maps.Clone(d.shared)
		w.eachShared(func(key string, size uint64) {
			d.shared[key] = max(size, d.shared[key])
		})
	}
	return d
}

func (r *route) diskFits() bool {
	if r.m.volumes.space != nil {
		return r.m.volumes.fits(r.writes, false)
	}
	return r.m.disk >= r.scratch
}

func (r *route) diskPossible() bool {
	if r.m.volumes.space != nil {
		return r.m.volumes.fits(r.writes, true)
	}
	return r.m.diskCeil >= r.scratch
}

func (p *pass) reclaim(r *route) {
	m := r.m
	id := m.v.ID
	if m.volumes.space == nil {
		need := uint64(r.scratch)
		if r.missing != nil {
			need = max(need, r.preparationDisk())
		}
		p.out.DiskNeed[id] = max(p.out.DiskNeed[id], need)
		return
	}
	retry := r.j.v.Refusals.Disk(id)
	production := r.j.v.Class == "production" && retry.Presses(p.now)
	kept := production && retry.OnlyDelayed(m.v)
	if id == p.s.StoreHost && r.diskBlocked && m.setupFree > 0 && retry.Presses(p.now) && p.template(r.j, r.vi, m).missing == nil {
		roomy := *r
		roomy.block = nil
		if p.fitRoute(&roomy).startable() {
			p.out.WantCold(r.j.v.ID, p.s.StoreVolume, m.v.Sample, production, func(id string) uint64 {
				v := m.volumes.space[id]
				need := contract.AddBytes(v.committed, m.volumes.additional(r.writes, id))
				if r.writes.spare && v.reach >= contract.AddBytes(v.committed, v.kept) {
					need = contract.AddBytes(need, v.kept)
				}
				return need
			})
		}
	}
	for _, on := range m.v.Sample.Disk {
		v := m.volumes.space[on.ID]
		added := m.volumes.additional(r.writes, on.ID)
		need := contract.AddBytes(v.committed, added)
		if !v.lacks(added, !production) && !(kept && added > 0) {
			continue
		}
		if production {
			need -= v.landing // the worker would keep that room from the work it was granted to
		}
		p.out.WantDisk(id, on, need, production)
		if production {
			v.kept, v.reach = p.out.ProductionNeed[id][on.ID], on.RoomBytes
			if on.Idle != nil {
				v.reach = on.Reach(true)
			}
			m.volumes.space = maps.Clone(m.volumes.space)
			m.volumes.space[on.ID] = v
		}
	}
}

// diskShort says why r's machine can't free the disk r needs, or "".
func (r *route) diskShort() string {
	for i := range r.m.v.Sample.Disk {
		on := &r.m.v.Sample.Disk[i]
		if on.Idle == nil || r.m.volumes.space == nil {
			continue
		}
		if why := on.Short(r.m.volumes.additional(r.writes, on.ID), r.j.v.Class == "production"); why != "" {
			return why
		}
	}
	return ""
}

// yieldDisk has less urgent builds on r's machine give up their disk when it
// is all r's job lacks there.
func (p *pass) yieldDisk(r *route) bool {
	m, id := r.m, r.m.v.ID
	if _, taken := p.out.Yields[id]; taken || !r.j.v.Refusals.Disk(id).Presses(p.now) || m.volumes.space == nil || r.block != nil && !r.diskBlocked || r.diskFits() {
		return false
	}
	roomy := *r
	roomy.block = nil
	if p.fitRoute(&roomy); !roomy.fits || roomy.fence != nil {
		return false
	}
	key, ok := m.v.YieldForDisk(r.j.rank.tier, p.s.BuildTiers, func(freed map[string]uint64) bool {
		on := m.volumes
		on.space = maps.Clone(on.space)
		for volume, bytes := range freed {
			v := on.space[volume]
			v.free = contract.AddBytes(v.free, bytes)
			on.space[volume] = v
		}
		return on.fits(r.writes, false)
	})
	if ok {
		if p.out.Yields == nil {
			p.out.Yields = map[string]string{}
		}
		p.out.Yields[id] = key
	}
	return ok
}

// withDiskRoom prices a disk-only change using the same incremental
// charges as admission. The copy can never alter the live allocation.
func (m *machine) withDiskRoom(j *contract.JobView, v contract.Variant) (*machine, uint64) {
	on := *m
	if m.volumes.space == nil {
		need := clampBytes(j.DiskDemand(v, m.v, true))
		if m.disk >= need || need > m.diskCeil {
			return m, 0
		}
		on.disk = m.diskCeil
		return &on, uint64(need - m.disk)
	}
	demand := m.volumes.atLeast(setupDemand(j, v.ForInventory(m.v.Inventory), m.v, nil, 0), j.Refusals.Disk(m.v.ID).Missing(m.v))
	if m.volumes.fits(demand, false) || !m.volumes.fits(demand, true) {
		return m, 0
	}
	on.volumes.space = maps.Clone(m.volumes.space)
	var shortage uint64
	for id, room := range on.volumes.space {
		need := contract.AddBytes(room.committed, m.volumes.additional(demand, id))
		if need > room.limit {
			return m, 0
		}
		shortage = contract.AddBytes(shortage, need-min(need, room.free))
		room.free, room.below = room.limit, false
		on.volumes.space[id] = room
	}
	return &on, shortage
}
