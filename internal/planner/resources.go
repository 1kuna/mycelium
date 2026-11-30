package planner

import (
	"cmp"
	"slices"
)

type pool struct {
	total, free, margin, held, commitment int64
	measured                              bool
}

func newPool(m Memory) pool {
	margin := max(m.IdleBurst, m.OwnerReserve, m.StopMargin, 0)
	total := max(0, m.Total)
	free := max(0, m.Free)
	if total > 0 {
		free = min(total, free)
	}
	return pool{total: total, free: free, margin: margin, held: max(0, m.OwnersHold), measured: m.Measured}
}

func (p pool) slack() int64 { return p.free - p.margin - p.held }

func (p pool) reach() int64 {
	reach := p.slack() + p.commitment
	if p.total > 0 {
		reach = min(reach, max(0, p.total-p.margin))
	}
	return max(0, reach)
}

func (f Footprint) resident() int64 { return max(0, f.Resident) }

func (f Footprint) commitment() int64 {
	peak := max(f.resident(), f.HighWater)
	if f.Lend {
		return peak
	}
	return max(peak, f.Expected)
}

func (p *pool) account(f Footprint, sign int64) {
	held := f.commitment() - f.resident()
	p.held += sign * held
	p.commitment += sign * f.commitment()
	// The sampled free reading already excludes the resident footprint.
	// Only a projection of a release adds it back.
	if sign < 0 {
		p.free += f.resident()
	}
}

type deviceRoom struct {
	Device
	pool
	demand int
}

func (d deviceRoom) size(s Size) int64 {
	if s.CommitmentKnown || s.Commitment > 0 {
		return max(s.Minimum, s.Commitment)
	}
	if s == (Size{}) || s.Raised <= 0 && s.Peak <= 0 && s.FamilyPeak <= 0 {
		// Unmeasured discrete work gets a whole card. Current contention
		// cannot turn it into a smaller estimate.
		return max(s.Minimum, d.reach(), d.total-d.margin)
	}
	return sizeFor(s, d.reach())
}

type machineRoom struct {
	Machine
	ram      pool
	cores    int
	starts   int
	devices  []deviceRoom
	disks    []Disk
	attempts []Attempt
}

func roomFor(m Machine) machineRoom {
	r := machineRoom{Machine: m, ram: newPool(m.RAM), cores: m.Cores, disks: slices.Clone(m.Disks)}
	for _, d := range m.Devices {
		r.devices = append(r.devices, deviceRoom{Device: d, pool: newPool(d.Memory)})
	}
	slices.SortFunc(r.devices, func(a, b deviceRoom) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return r
}

func (r machineRoom) clone() machineRoom {
	r.devices = slices.Clone(r.devices)
	r.disks = slices.Clone(r.disks)
	return r
}

func (r *machineRoom) account(a Attempt, sign int64) {
	r.ram.account(a.RAM, sign)
	for i := range r.devices {
		d := &r.devices[i]
		if f, ok := a.Devices[d.ID]; ok && !d.Unified {
			d.account(f, sign)
		}
	}
	if sign < 0 {
		r.cores += a.Cores
	}
}

func (r machineRoom) ramSlack() int64 {
	if r.Slice != nil {
		return min(r.ram.slack(), r.Slice.Memory-r.ram.commitment)
	}
	return r.ram.slack()
}

func (r machineRoom) ramReach() int64 {
	if r.Slice != nil {
		return min(r.ram.reach(), r.Slice.Memory)
	}
	return r.ram.reach()
}

func (r machineRoom) diskFits(v Variant) bool {
	if len(r.disks) == 0 {
		return r.StorageChecked
	}
	for i, d := range r.disks {
		need, required := v.DiskBytes[d.ID]
		if (required || i == 0 && !r.StorageChecked) && (!d.Measured || d.Free < d.Floor || need > d.Free-d.Floor) {
			return false
		}
	}
	for id := range v.DiskBytes {
		if !slices.ContainsFunc(r.disks, func(d Disk) bool { return d.ID == id }) {
			return false
		}
	}
	return true
}

func sizeFor(s Size, reach int64) int64 {
	switch {
	case s.Commitment > 0:
		return max(s.Minimum, s.Commitment)
	case s.Raised > 0:
		return max(s.Minimum, s.Peak, min(s.Raised, reach))
	case s.Peak > 0:
		return max(s.Minimum, s.Peak)
	case s.FamilyPeak > 0:
		return max(s.Minimum, s.FamilyPeak)
	default:
		// Hints for first runs never turn a physical fit into a permanent veto.
		for _, estimate := range []int64{s.Hint, s.Prior} {
			if estimate > 0 {
				return max(s.Minimum, min(estimate, reach))
			}
		}
		return max(s.Minimum, reach)
	}
}

func combinedSize(ram, device Size, reach int64) int64 {
	if device == (Size{}) {
		return sizeFor(ram, reach)
	}
	ram.Minimum += device.Minimum
	// A combined measurement must come from a single unified-memory sample.
	// Legacy separate declarations are useful only as a first-run hint.
	if ram.Peak > 0 || ram.Raised > 0 || ram.FamilyPeak > 0 {
		return sizeFor(ram, reach)
	}
	ram.Hint += device.Hint
	return sizeFor(ram, reach)
}

func (r *machineRoom) consume(c choice, sign int64) {
	r.starts += int(sign)
	r.cores -= int(sign) * c.start.Cores
	r.ram.account(Footprint{Expected: c.start.RAM}, sign)
	for i, index := range c.devices {
		d := &r.devices[index]
		if !d.Unified {
			d.account(Footprint{Expected: c.start.DeviceRAM[i]}, sign)
		}
	}
	for i := range r.disks {
		r.disks[i].Free -= sign * max(0, c.variant.DiskBytes[r.disks[i].ID])
	}
}
