package pour

import (
	"time"

	"mycelium/v7/contract"
)

// broken is a machine that failed to set up several jobs the same way, with
// none set up since. The fault is likely its own, so each further job would
// only learn the same again.
type broken struct {
	detail string
	last   time.Time // the latest failure
	jobs   int
	recipe string // the one environment they all needed; empty if they differ
	trying bool   // a job is finding out now whether it works again
}

func environment(v *contract.Variant) string {
	if v.Environment == nil {
		return ""
	}
	return v.Environment.Key
}

func (p *pass) brokenSetups(m *machine) *broken {
	ways := map[string]*broken{}
	var worst *broken
	for i := range p.s.Jobs {
		v := &p.s.Jobs[i]
		for k := range v.Variants {
			x := &v.Variants[k]
			f := v.LaunchFailures[m.v.ID][contract.VariantKeyOn(*x, m.v.Inventory.KindFor(x.Target))]
			if !f.Setup || !f.Recent(m.v.Session, m.v.Version, m.v.Inventory.Fingerprint, p.now) {
				continue
			}
			b := ways[f.Detail]
			if b == nil {
				b = &broken{detail: f.Detail, recipe: environment(x)}
				ways[f.Detail] = b
			}
			if b.jobs++; b.recipe != environment(x) {
				b.recipe = ""
			}
			b.last = later(b.last, f.FailedAt())
			if worst == nil || b.jobs > worst.jobs {
				worst = b
			}
			break
		}
	}
	if worst == nil || worst.jobs < 2 {
		return nil
	}
	for recipe, at := range m.v.SetUp {
		if at.After(worst.last) && (worst.recipe == "" || worst.recipe == recipe) {
			return nil // it works again
		}
	}
	for i := range m.v.Running {
		a := &m.v.Running[i]
		j := p.jobs[a.Ref.Job]
		if j == nil || !a.Prepare || a.Variant < 0 || a.Variant >= len(j.v.Variants) || !worst.covers(&j.v.Variants[a.Variant]) {
			continue
		}
		if a.Launching {
			worst.trying = worst.trying || !a.Exited
		} else if a.StartedAt.Add(-a.RunBeforeReport).After(worst.last) {
			return nil // it does, though the queue has restarted since
		}
	}
	return worst
}

func (b *broken) covers(v *contract.Variant) bool {
	return environment(v) != "" && (b.recipe == "" || b.recipe == environment(v))
}

// breaks is what keeps r's job from being set up on m, or nil. Work someone
// waits on is not held up by what happened to other jobs.
func (m *machine) breaks(r *route) *broken {
	if b := m.broken; b != nil && !urgent(r.j) && b.covers(r.v) && !r.v.Prepared(isPrivate(r.j.v, r.v), m.v) {
		return b
	}
	return nil
}
