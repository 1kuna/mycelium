package pour

import (
	"fmt"
	"maps"
	"slices"

	"mycelium/v7/contract"
)

// disk is what a machine may still write. State and cache can be two roots
// of one volume, so each charge is summed per volume. Copies share their maps.
type disk struct {
	state, cache string // volume IDs
	vols         map[string]vol
	have         map[string]bool   // cache keys already there
	coming       map[string]uint64 // cache keys being written, at their largest size, or read
	private      map[contract.AttemptRef]uint64
	copies       map[string]copying // cache keys an attempt is writing now
	freed        uint64             // on state, by work that is gone or leaves
	dropped      uint64             // on cache, by copies whose writers leave
	kept         map[string]kept    // by volume
}

// copying is a cache copy its attempt has not finished. It goes with the attempt.
type copying struct {
	by    contract.AttemptRef
	bytes uint64
}

// kept is what this pass wants kept for waiting production, which its worker
// does while production can still have that much (reach).
type kept struct{ bytes, reach uint64 }

// lacks says whether n more bytes don't fit on a volume now, beside the room
// kept for production if they are for other work.
func (d disk) lacks(id string, n uint64, spare bool) bool {
	v := d.vols[id]
	return v.unsettled || contract.AddBytes(d.taken(id, spare), n) > v.free
}

// taken is what a write on a volume has to fit beside.
func (d disk) taken(id string, spare bool) uint64 {
	spent := d.vols[id].spent
	if k := d.kept[id]; spare && k.reach >= contract.AddBytes(spent, k.bytes) {
		return contract.AddBytes(spent, k.bytes)
	}
	return spent
}

type vol struct {
	free, most, spent uint64
	idle              contract.IdleDisk // what evicting unused files adds to free
	landing           uint64            // the part of spent that other work was granted but hasn't reserved yet
	over              uint64            // what has to go before any of it is free
	unsettled         bool              // its writes are not all accounted for yet
}

// writes is what one start adds. Shared content is charged once per machine.
type writes struct {
	state, cache uint64
	shared       map[string]uint64
	spare        bool // a start that is not for production
}

func newDisk(m *contract.MachineView) disk {
	d := disk{freed: m.DiskLeaving, vols: map[string]vol{}, have: make(map[string]bool, len(m.Cached)+len(m.Ready)), coming: map[string]uint64{}, private: map[contract.AttemptRef]uint64{}, copies: map[string]copying{}}
	var least *contract.DiskVolume
	for i := range m.Sample.Disk {
		v := &m.Sample.Disk[i]
		if v.StateRoot {
			d.state = v.ID
		}
		if v.CacheRoot {
			d.cache = v.ID
		}
		if least == nil || v.RoomBytes < least.RoomBytes {
			least = v
		}
	}
	// A worker that does not name its roots writes to its smallest volume.
	if least != nil && d.state == "" && d.cache == "" {
		d.state, d.cache = least.ID, least.ID
	}
	for _, v := range m.Sample.Disk {
		on := vol{free: v.RoomBytes, most: v.LentBytes, unsettled: v.WritesUnpaired}
		on.over = v.OverBytes
		if v.Idle != nil {
			on.idle = *v.Idle
		}
		for _, w := range v.Writes {
			on.spent = contract.AddBytes(on.spent, w.Remaining)
			if w.Content != "" && v.ID == d.cache {
				d.coming[w.Content] = contract.AddBytes(d.coming[w.Content], w.Peak)
				if w.Owner.Job != "" {
					d.copies[w.Content] = copying{w.Owner, contract.AddBytes(d.copies[w.Content].bytes, w.Peak)}
				}
			} else if w.Content == "" && w.Owner.Job != "" && v.ID == d.state {
				d.private[w.Owner] = contract.AddBytes(d.private[w.Owner], w.Peak)
			}
		}
		d.vols[v.ID] = on
	}
	for _, k := range m.Cached {
		d.have[k] = true
	}
	for _, k := range m.Ready {
		d.have["env/"+k] = true
	}
	if len(m.Preparing) > 0 {
		builds := map[string]uint64{}
		for key, bytes := range m.Preparing {
			builds["env/"+key] = bytes
		}
		d = d.spend(writes{shared: builds})
	}
	return d
}

// writesOf is what j writes on m as v. a is its attempt when it already runs
// there, and private is what that attempt has reserved so far.
func writesOf(j *contract.JobView, v *contract.Variant, m *contract.MachineView, a *contract.RunningAttempt, private uint64) writes {
	d := j.PrivateDisk
	growth := d.Writes(*v)
	if a != nil && !a.Launching {
		return writes{state: growth - min(private, growth)}
	}
	alone := isPrivate(j, v)
	w := writes{shared: map[string]uint64{}, spare: j.Class != "production"}
	share := func(key string, size uint64) { w.shared[key] = max(w.shared[key], size) }
	switch s := j.SetupDisk; {
	case s == nil:
		w.state = d.InputBytes
	case alone || !m.Inventory.RetainsData(0):
		w.state = contract.AddBytes(s.Copies, s.UnkeyedCache)
		for _, size := range s.Cache {
			w.state = contract.AddBytes(w.state, size)
		}
	default:
		w.state, w.cache = s.Copies, s.UnkeyedCache
		for key, size := range s.Cache {
			share(key, size)
		}
	}
	recipe := func(r *contract.EnvironmentRecipe) {
		if r == nil {
			return
		}
		size := r.BuildDisk(m.BuildStaging)
		if !v.ReusesRecipe(r, alone, m) {
			w.state = contract.AddBytes(w.state, size)
		} else if !slices.Contains(m.Ready, r.Key) {
			share("env/"+r.Key, size)
		}
	}
	recipe(v.Environment)
	for i := range v.SidecarEnvironments {
		recipe(&v.SidecarEnvironments[i])
	}
	w.state = contract.AddBytes(w.state, growth)
	w.state -= min(private, w.state)
	return w
}

func (d disk) added(w writes, id string) uint64 {
	var n uint64
	if id == d.state {
		n = w.state
	}
	if id == d.cache {
		n = contract.AddBytes(n, w.cache)
		for key, size := range w.shared {
			if !d.have[key] {
				n = contract.AddBytes(n, size-min(size, d.coming[key]))
			}
		}
	}
	return n
}

// reads is what w would take out of id's idle files by reading them.
func (d disk) reads(w writes, id string) (n uint64) {
	for key, size := range w.shared {
		if id == d.cache && d.have[key] && d.coming[key] == 0 {
			n = contract.AddBytes(n, size)
		}
	}
	return n
}

// atLeast raises w to the room a refused write turned out to need.
func (d disk) atLeast(w writes, need map[string]uint64) writes {
	for id, bytes := range need {
		more := bytes - min(bytes, d.added(w, id))
		if id == d.state {
			w.state = contract.AddBytes(w.state, more)
		} else if id == d.cache {
			w.cache = contract.AddBytes(w.cache, more)
		}
	}
	return w
}

// fits asks for room now, or with empty for room once everything else on
// the machine is gone.
func (d disk) fits(w writes, empty bool) bool {
	for id, v := range d.vols {
		n := d.added(w, id)
		if empty && n > v.most || !empty && n > 0 && d.lacks(id, n, w.spare) {
			return false
		}
	}
	return len(d.vols) > 0
}

// lendingShort explains a failed fit against the empty machine's disk limit.
func (d disk) lendingShort(w writes, volumes []contract.DiskVolume) string {
	for _, volume := range volumes {
		needed, lent := d.added(w, volume.ID), d.vols[volume.ID].most
		if needed > lent {
			if volume.ReserveBytes == 0 {
				return fmt.Sprintf("its files need %d bytes of disk, with %d bytes lent by this machine and %d bytes free", needed, lent, volume.FreeBytes)
			}
			return fmt.Sprintf("its files need %d bytes of disk, with %d bytes lent by this machine, %d bytes free, and %d bytes reserved for the system", needed, lent, volume.FreeBytes, volume.ReserveBytes)
		}
	}
	return "its files need more disk than this machine lends"
}

// diskAfter is m's disk once the work g marks has gone and its files with it.
func (m *machine) diskAfter(g gone) disk {
	d := m.disk
	for _, h := range m.holds {
		if g != nil && g(h) {
			d.freed = contract.AddBytes(d.freed, h.disk)
		}
	}
	if g != nil {
		for key, c := range d.copies {
			if m.drops(key, c, g) {
				d.dropped = contract.AddBytes(d.dropped, c.bytes)
				d = d.without(key)
			}
		}
	}
	return d
}

// drops says whether a copy goes with the work g marks. Another job there
// that reads the same file writes it in its place.
func (m *machine) drops(key string, c copying, g gone) bool {
	return !slices.ContainsFunc(m.holds, func(h *hold) bool { return !g(h) && (h.a != nil && h.a.Ref == c.by || h.caches(key)) })
}

// dropCopies has whoever still wants a file write it all, once the work
// copying it leaves.
func (m *machine) dropCopies() {
	for key, c := range m.disk.copies {
		if m.drops(key, c, func(h *hold) bool { return h.leaves }) {
			m.disk, m.base = m.disk.without(key), m.base.without(key)
		}
	}
}

// without is d once nobody is writing key any more.
func (d disk) without(key string) disk {
	if _, ok := d.coming[key]; ok {
		d.coming = maps.Clone(d.coming)
		delete(d.coming, key)
	}
	return d
}

func (h *hold) caches(key string) bool {
	if h.j == nil || h.j.v.SetupDisk == nil {
		return false
	}
	_, ok := h.j.v.SetupDisk.Cache[key]
	return ok
}

// later says whether there is room for r's job once unused files are evicted
// and all writes under way are accounted for, or now if they have to be already.
func (d disk) later(r *route, now bool) bool {
	for id, v := range d.vols {
		idle := v.idle.ForOthers
		if r.j.v.Class == "production" {
			idle = v.idle.ForProduction
		}
		idle -= min(idle, d.reads(r.writes, id))
		freed := uint64(0)
		if id == d.state {
			freed = d.freed
		}
		if id == d.cache {
			freed = contract.AddBytes(freed, d.dropped)
		}
		if idle == 0 { // or evicting files makes up for that already
			freed -= min(freed, v.over)
		}
		idle = contract.AddBytes(idle, freed)
		if n := d.added(r.writes, id); n > 0 && (now && v.unsettled || contract.AddBytes(d.taken(id, r.writes.spare), n) > contract.AddBytes(v.free, idle)) {
			return false
		}
	}
	return true
}

// waits says how r's job gets the disk it lacks here.
func (d disk) waits(r *route) string {
	evicts := d
	evicts.freed, evicts.dropped = 0, 0
	switch {
	case evicts.later(r, false):
		return "needs more disk: the sweep evicts cache nobody is using"
	case d.later(r, false):
		return "needs more disk: work that ended there still has to deliver its results and delete its files"
	}
	return d.short(r.writes)
}

// diskShort says why r's machine can't have the disk r needs, whatever its
// worker evicts, or "". Only work there that leaves gives it back.
func (r *route) diskShort() string {
	for _, on := range r.m.v.Sample.Disk {
		if why := on.Short(r.m.disk.added(r.writes, on.ID), r.j.v.Class == "production"); why != "" {
			return why
		}
	}
	return ""
}

// short says what w lacks on the first volume it does not fit.
func (d disk) short(w writes) string {
	for _, id := range sortedKeys(d.vols) {
		v := d.vols[id]
		if n, room := d.added(w, id), v.free-min(v.free, d.taken(id, w.spare)); n > room {
			return fmt.Sprintf("waiting for disk headroom (%d bytes needed, %d bytes of room in the storage reservation)", n, room)
		}
	}
	return "waiting for its worker to account for writes under way"
}

func (d disk) spend(w writes) disk {
	d.vols = maps.Clone(d.vols)
	for id, v := range d.vols {
		n := d.added(w, id)
		v.spent = contract.AddBytes(v.spent, n)
		if w.spare {
			v.landing = contract.AddBytes(v.landing, n)
		}
		n = d.reads(w, id)
		v.idle.ForProduction -= min(n, v.idle.ForProduction)
		v.idle.ForOthers -= min(n, v.idle.ForOthers)
		d.vols[id] = v
	}
	if len(w.shared) > 0 {
		d.coming = maps.Clone(d.coming)
		for key, size := range w.shared {
			d.coming[key] = max(size, d.coming[key])
		}
	}
	return d
}
