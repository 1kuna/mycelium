package myce

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// Component exclusions were removed under MY-69 (single-path item 10). For
// one release, exclusions stored by the previous release stay enforced,
// read-only, and show in status. None can be added. One that maps to a host
// or card clears with `myce host on HOST [--device ID]`. Delete this file
// the release after.

// storedExclusionMatches reports an active stored exclusion covering this
// accelerator. A whole-host exclusion is a drain and is matched there.
func (q *Queue) storedExclusionMatches(host, platform, identity string) bool {
	for _, p := range q.s.ComponentExclusions {
		if p.Active && !p.wholeHost() && p.matchesComponent(host, platform, identity) {
			return true
		}
	}
	return false
}

// clearStoredHostExclusions runs inside host on: it ends the host's stored
// whole-host, kind and platform exclusions. Card lists clear per card.
func (q *Queue) clearStoredHostExclusions(host string) {
	for key, p := range q.s.ComponentExclusions {
		if p.Active && p.Host == host && len(p.Devices) == 0 {
			q.endStoredExclusion(key, p)
		}
	}
}

// clearStoredDeviceExclusion runs inside host on --device: it takes this card
// out of the host's stored card lists.
func (q *Queue) clearStoredDeviceExclusion(host, platform, identity string) {
	card := ExclusionDevice{Platform: platform, Identity: identity}
	for key, p := range q.s.ComponentExclusions {
		if !p.Active || p.Host != host || !slices.Contains(p.Devices, card) {
			continue
		}
		p.Devices = slices.DeleteFunc(slices.Clone(p.Devices), func(d ExclusionDevice) bool { return d == card })
		if len(p.Devices) == 0 {
			q.endStoredExclusion(key, p)
			continue
		}
		p.Revision, p.UpdatedAt = p.Revision+1, q.clock.Now()
		q.s.ComponentExclusions[key] = p
	}
}

func (q *Queue) endStoredExclusion(key string, p ComponentExclusion) {
	p.Active, p.Revision, p.UpdatedAt = false, p.Revision+1, q.clock.Now()
	q.s.ComponentExclusions[key] = p
}

func storedExclusionHolds(exclusions map[string]ComponentExclusion) []Hold {
	var out []Hold
	for _, p := range exclusions {
		if !p.Active {
			continue
		}
		h := scopedHold("component_exclusion", p.Selector, fmt.Sprintf("stored by the previous release, set by %s since %s; reason=%q; exclusions were removed (MY-69) and no new ones can be added", p.SetBy, p.UpdatedAt.UTC().Format(time.RFC3339), p.Reason), true)
		switch {
		case p.Host == "":
			h.Clears = "nothing in this release: it applies to every host, not one host or card"
			h.Next = "operator: take the affected cards out with myce host off HOST --device ID; this record goes with the next release"
		case len(p.Devices) > 0:
			var cards []string
			for _, d := range p.Devices {
				cards = append(cards, "myce host on "+p.Host+" --device "+d.Identity)
			}
			h.Next = "operator: run " + strings.Join(cards, ", then ") + " when the cards should run work"
		default:
			h.Next = "operator: run myce host on " + p.Host + " when the host should run this work"
		}
		out = append(out, h)
	}
	return out
}
