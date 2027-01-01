package pour

import (
	"slices"

	"mycelium/v7/contract"
)

func emptied(*hold) bool { return true }

// A lost attempt can raise a quote only into space this route can open.
// Preserve the ordinary quote wherever the incomplete reading adds nothing.
func (r *route) sizeLostHost(floor int64) {
	m := r.m
	limit := m.empty
	if r.guest != "" {
		limit = min(limit, m.freeFor(r, r.guest, emptied))
	}
	if r.est.HostSource != contract.MemoryHardLimit && r.est.HostSource != contract.MemoryDoubled {
		if host := min(floor, limit); host > r.ram {
			r.ram, r.stated[0] = host, max(host, r.stated[0])
			r.est.HostSource, r.est.CheckoutHost, r.unsized[0] = contract.MemoryLearned, false, false
		}
	}
	r.lostShort = r.ram < floor
}

func (p *pass) sizeLostCards(r *route, compatible []*card) {
	footprint := func(share int64, width int) uint64 {
		return min(uint64(share), ^uint64(0)/uint64(width)) * uint64(width)
	}
	floor := r.est.LostCard
	best := footprint(r.card, r.width)
	if floor <= best {
		return
	}
	if r.est.CardSource != contract.MemoryDoubled {
		m := r.m
		empty := make(map[*card]int64, len(compatible))
		var shares []int64
		for _, c := range compatible {
			if c.d.Unified || c.pool == nil || c.off != "" || p.s.Policy.DeviceHeld(m.v.ID, *c.d, r.j.v, r.v) {
				continue
			}
			if room := min(clamp(c.d.MemoryBytes), m.freeFor(r, c.d.ID, emptied)); room > 0 {
				empty[c] = room
				shares = append(shares, room)
			}
		}
		slices.Sort(shares)
		width := r.width
		maxWidth := width
		if r.v.Shardable && !r.squeezed {
			maxWidth = len(shares)
		}
		for n := width; n <= maxWidth && n <= len(shares) && best < floor; n++ {
			full := clamp((floor-1)/uint64(n) + 1)
			var previous int64
			for _, room := range slices.Backward(shares[:len(shares)-n+1]) {
				share := min(full, room)
				if share == previous {
					continue
				}
				if footprint(share, n) <= best {
					break
				}
				previous = share
				trial := *r
				trial.width, trial.card = n, share
				trial.cards = slices.DeleteFunc(slices.Clone(compatible), func(c *card) bool { return empty[c] < share })
				if !m.fitsEmpty(&trial) {
					continue
				}
				trial.stated[1] = share
				if n == width {
					trial.stated[1] = max(share, r.stated[1])
				} else if least := r.v.MinDeviceBytes; least > 0 {
					trial.leastCard = clamp((least-1)/uint64(n) + 1)
				}
				trial.est.CardSource, trial.unsized[1] = contract.MemoryLearned, false
				*r, best = trial, footprint(share, n)
				break
			}
		}
	}
	r.lostShort = r.lostShort || best < floor
}
