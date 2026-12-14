package plan

import (
	"cmp"
	"slices"
)

// CopyHolder is one machine as it stands for one file the queue references.
type CopyHolder struct {
	Machine   string
	Hosts     []string // every host this machine needs to be reachable, itself included
	Present   bool     // checking in, lending and allowed to retain data
	Kept      bool     // reported kept by the machine's current session
	Cached    bool     // holds the bytes in its evictable cache
	Keeping   bool     // asked to keep, not yet confirmed
	Releasing bool     // asked to drop: counts for nothing
	Storage   bool     // the operator marked this machine as storage
	WantsOut  bool     // its disk need exceeds what its cache can free
	Room      uint64   // bytes left inside its reservation, cache counted as room
}

// CopyDecision asks at most one machine to keep the file and any number to
// drop it. Sources are the present machines the keeper may fetch from; it
// is empty when the keeper already has the bytes.
type CopyDecision struct {
	Keep    string
	Sources []string
	Drop    []string
}

func (h CopyHolder) counts() bool { return h.Present && h.Kept && !h.Releasing }

func independent(a, b CopyHolder) bool {
	return !slices.ContainsFunc(a.Hosts, func(host string) bool { return slices.Contains(b.Hosts, host) })
}

// safe reports two counted copies that no single host takes away.
func safe(hs []CopyHolder) bool {
	for i, a := range hs {
		for _, b := range hs[i+1:] {
			if a.counts() && b.counts() && independent(a, b) {
				return true
			}
		}
	}
	return false
}

func without(hs []CopyHolder, machine string) []CopyHolder {
	return slices.DeleteFunc(slices.Clone(hs), func(h CopyHolder) bool { return h.Machine == machine })
}

// better orders keepers: storage machines, then machines that already have
// the bytes, then the most room. Drops take the same order reversed.
func better(a, b CopyHolder) int {
	return cmp.Or(
		-cmp.Compare(rank(a.Storage), rank(b.Storage)),
		-cmp.Compare(rank(a.Cached), rank(b.Cached)),
		-cmp.Compare(a.Room, b.Room),
		cmp.Compare(a.Machine, b.Machine))
}

func rank(b bool) int {
	if b {
		return 1
	}
	return 0
}

// PlaceCopies decides one file. A condemned file is dropped everywhere.
// Otherwise a copy is added while the file is not safe or a holder wants
// out, and a holder is dropped only when two independent copies remain
// without it.
func PlaceCopies(size uint64, condemned bool, hs []CopyHolder) CopyDecision {
	var d CopyDecision
	if condemned {
		for _, h := range hs {
			if h.Present && h.Kept {
				d.Drop = append(d.Drop, h.Machine)
			}
		}
		return d
	}
	hs = slices.Clone(hs)
	slices.SortFunc(hs, better)

	// Drop holders that want out, then the worst, while the rest stay
	// safe. Any subset of these drops leaves the file safe.
	leaving := slices.Clone(hs)
	slices.Reverse(leaving)
	slices.SortStableFunc(leaving, func(a, b CopyHolder) int { return cmp.Compare(rank(b.WantsOut), rank(a.WantsOut)) })
	remaining := hs
	for _, h := range leaving {
		if h.counts() && safe(without(remaining, h.Machine)) {
			remaining = without(remaining, h.Machine)
			d.Drop = append(d.Drop, h.Machine)
		}
	}
	if len(d.Drop) > 0 || slices.ContainsFunc(hs, func(h CopyHolder) bool { return h.Present && h.Keeping }) {
		return d
	}

	for _, target := range hs {
		if !target.Present || target.Kept || !target.Cached && target.Room < size {
			continue
		}
		added := target
		added.Kept, added.Releasing = true, false
		with := append(without(hs, target.Machine), added)
		if !helps(hs, with, target) {
			continue
		}
		if !target.Cached {
			for _, h := range hs {
				if h.Present && (h.Kept && !h.Releasing || h.Cached) {
					d.Sources = append(d.Sources, h.Machine)
				}
			}
			if len(d.Sources) == 0 {
				return CopyDecision{}
			}
		}
		d.Keep = target.Machine
		return d
	}
	return d
}

// helps reports whether keeping on target makes an unsafe file safe, adds
// a first independent copy, lets a holder that wants out leave, or moves a
// copy from an unmarked machine to a storage machine.
func helps(before, with []CopyHolder, target CopyHolder) bool {
	if !safe(before) {
		return safe(with) || !slices.ContainsFunc(before, func(h CopyHolder) bool { return h.counts() && !independent(h, target) })
	}
	for _, h := range before {
		if h.counts() && (h.WantsOut || target.Storage && !h.Storage) && safe(without(with, h.Machine)) {
			return true
		}
	}
	return false
}
