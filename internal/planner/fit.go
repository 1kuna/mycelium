package planner

import (
	"cmp"
	"maps"
	"slices"
	"strings"
)

// Fit rechecks an exact start against current planner facts and provisional
// starts already applied in the same turn. An empty reason permits the
// original start. The caller checks row revisions, sessions and custody.
func Fit(s Snapshot, start Start) Reason {
	miss := Reason{Kind: CannotRun, Machine: start.Machine, Code: "planned_route_missing"}
	jIndex := slices.IndexFunc(s.Jobs, func(j Job) bool { return j.ID == start.Job })
	if jIndex < 0 {
		return miss
	}
	j := s.Jobs[jIndex]
	if j.Blocker.Kind != "" {
		return j.Blocker
	}
	if j.Wait != "" {
		return Reason{Kind: j.Wait}
	}
	p, machines := placementRooms(s)
	i, ok := machines[start.Machine]
	if !ok || len(start.DeviceRAM) != 0 && len(start.DeviceRAM) != len(start.Devices) {
		return miss
	}
	room := p.rooms[i]
	var wait Reason
	for _, v := range j.Variants {
		if v.ID != start.Variant || v.Machine != "" && v.Machine != room.ID || !devicesAllowed(v, start.Devices) {
			continue
		}
		v.DeviceIDs = start.Devices
		c, reason := room.fits(j, v, len(start.Devices) != 0 && len(start.DeviceRAM) == 0)
		if reason.Kind == "" {
			if sameStartResources(start, c.start) {
				return Reason{}
			}
			reason = Reason{Kind: StartingSoon, Machine: start.Machine, Code: "planned_resources_changed"}
		}
		wait = EarlierWait(wait, reason)
	}
	if wait.Kind == "" {
		return miss
	}
	return wait
}

func devicesAllowed(v Variant, devices []string) bool {
	if v.Backend == "cpu" {
		return len(devices) == 0
	}
	if len(devices) != max(1, v.Devices) {
		return false
	}
	for i, device := range devices {
		if !allows(v.DeviceIDs, device) || slices.Contains(devices[:i], device) {
			return false
		}
	}
	return true
}

func sameStartResources(a, b Start) bool {
	if a.Cores != b.Cores || a.RAM != b.RAM || !maps.Equal(a.DiskBytes, b.DiskBytes) ||
		len(a.Devices) != len(b.Devices) || len(a.DeviceRAM) != len(b.DeviceRAM) {
		return false
	}
	for i, id := range a.Devices {
		j := slices.Index(b.Devices, id)
		if j < 0 || len(a.DeviceRAM) > 0 && a.DeviceRAM[i] != b.DeviceRAM[j] {
			return false
		}
	}
	return true
}

type choice struct {
	start   Start
	variant Variant
	devices []int
}

func (r machineRoom) allows(j Job, v Variant) bool {
	if r.OffLimits || r.Departed || v.Machine != "" && v.Machine != r.ID ||
		v.OS != "" && v.OS != r.OS || v.Arch != "" && v.Arch != r.Arch {
		return false
	}
	h := j.Requirement
	switch h.Category {
	case "architecture", "data_residency":
		if strings.TrimSpace(h.Explanation) != "" &&
			(!allows(h.Machines, r.ID) || slices.Contains(h.ExcludedMachines, r.ID) ||
				!allows(h.Architectures, r.Arch) || !allows(h.Backends, v.Backend)) {
			return false
		}
	}
	return slices.IndexFunc(j.Isolation, func(mode string) bool {
		return !slices.Contains(r.Isolation, mode)
	}) < 0 && (r.Slice == nil || allows(r.Slice.Tiers, j.Tier))
}

func allows[T comparable](list []T, value T) bool {
	return len(list) == 0 || slices.Contains(list, value)
}

func (r machineRoom) fits(j Job, v Variant, unified bool) (choice, Reason) {
	miss := Reason{Kind: CannotRun, Machine: r.ID}
	if !r.allows(j, v) || v.Backend == "" {
		return choice{}, miss
	}
	if v.Wait.Kind != "" {
		reason := v.Wait
		reason.Machine = r.ID
		return choice{}, reason
	}
	if r.SingleBatch && r.starts > 0 {
		return choice{}, Reason{Kind: StartingSoon, Machine: r.ID}
	}
	c := choice{variant: v, start: Start{Job: j.ID, Machine: r.ID, Variant: v.ID, Cores: max(1, v.Cores), DiskBytes: v.DiskBytes}}
	var deviceWait Reason
	if v.Backend != "cpu" {
		count := max(1, v.Devices)
		var compatible int
		for i, d := range r.devices {
			if d.Backend != v.Backend || d.OffLimits || d.Unified != unified || !allows(v.DeviceIDs, d.ID) {
				continue
			}
			if !unified && d.total > 0 && max(v.DeviceRAM.Peak, v.DeviceRAM.Minimum) > d.total {
				continue
			}
			compatible++
			if unified {
				c.devices = append(c.devices, i)
				continue
			}
			need := d.size(v.DeviceRAM)
			if !(d.measured || d.Memory.Fixed) || d.slack() < need || need == 0 && !v.DeviceRAM.CommitmentKnown ||
				v.DeviceRAM.Raised > 0 && need <= v.DeviceRAM.RetryFloor {
				deviceWait = EarlierWait(deviceWait, memoryReason(r.ID, d.ID, d.pool, need, d.slack()))
				continue
			}
			c.devices = append(c.devices, i)
		}
		if compatible < count {
			return choice{}, miss
		}
		if len(c.devices) >= count {
			if !unified {
				// Leave the roomiest cards available for later work that needs them.
				slices.SortStableFunc(c.devices, func(a, b int) int {
					x, y := r.devices[a], r.devices[b]
					return cmp.Or(cmp.Compare(x.demand, y.demand),
						cmp.Compare(x.slack()-x.size(v.DeviceRAM), y.slack()-y.size(v.DeviceRAM)))
				})
			}
			c.devices = c.devices[:count]
			deviceWait = Reason{}
			for _, i := range c.devices {
				d := r.devices[i]
				c.start.Devices = append(c.start.Devices, d.ID)
				if !unified {
					c.start.DeviceRAM = append(c.start.DeviceRAM, d.size(v.DeviceRAM))
				}
			}
		}
	} else if unified || v.Devices > 0 {
		return choice{}, miss
	}

	peak := max(v.RAM.Peak, v.RAM.Minimum)
	if unified {
		peak = max(peak, v.RAM.Minimum+v.DeviceRAM.Minimum)
	}
	if r.ram.total > 0 && peak > r.ram.total || r.Slice != nil && peak > r.Slice.Memory {
		return choice{}, miss
	}
	if r.OwnerUnavailable {
		return choice{}, Reason{Kind: NeedsOwner, Machine: r.ID}
	}
	if !r.diskFits(v) {
		return choice{}, Reason{Kind: NeedsOwner, Machine: r.ID, Pool: "disk"}
	}
	if r.Preparing || v.Preparing {
		return choice{}, Reason{Kind: Preparing, Machine: r.ID}
	}

	need := sizeFor(v.RAM, r.ramReach())
	if unified {
		need = combinedSize(v.RAM, v.DeviceRAM, r.ramReach())
	}
	if !r.ram.measured || need == 0 || need > r.ramSlack() || v.RAM.Raised > 0 && need <= v.RAM.RetryFloor {
		return choice{}, memoryReason(r.ID, "ram", r.ram, need, r.ramSlack())
	}
	if deviceWait.Kind != "" {
		return choice{}, deviceWait
	}
	if c.start.Cores > r.cores {
		return choice{}, Reason{Kind: StartingSoon, Machine: r.ID, Pool: "cores",
			Need: int64(c.start.Cores), Free: int64(r.cores)}
	}
	c.start.RAM = need
	return c, Reason{}
}

func memoryReason(machine, id string, p pool, need, slack int64) Reason {
	return Reason{Kind: WaitingForMemory, Machine: machine, Pool: id,
		Need: need, Free: p.free, Margin: p.margin, Held: p.held, Available: slack, Measured: p.measured}
}

// EarlierWait returns the reason for the route nearest an offer.
func EarlierWait(a, b Reason) Reason {
	order := func(kind Wait) int {
		switch kind {
		case StartingSoon:
			return 0
		case WaitingForMemory:
			return 1
		case Preparing:
			return 2
		case NeedsOwner:
			return 3
		case NeedsYou:
			return 4
		case CannotRun:
			return 5
		}
		return 6
	}
	if order(b.Kind) < order(a.Kind) ||
		order(b.Kind) == order(a.Kind) && cmp.Or(prefer(b.Code != "", a.Code != ""),
			cmp.Compare(b.Machine, a.Machine), cmp.Compare(b.Pool, a.Pool)) < 0 {
		return b
	}
	return a
}
