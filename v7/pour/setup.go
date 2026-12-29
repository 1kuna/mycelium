package pour

import (
	"slices"
	"time"

	"mycelium/v7/contract"
)

// broken is a recipe that failed to set up the same way for several jobs
// on a machine, with no successful setup since.
type broken struct {
	detail string
	last   time.Time // the latest failure
	jobs   int
	trying bool // a job is finding out now whether it works again
}

func environment(v *contract.Variant) string {
	if v.Environment == nil {
		return ""
	}
	return v.Environment.Key
}

func (p *pass) brokenSetups(m *machine) map[string]*broken {
	type failure struct{ recipe, reason string }
	ways := map[failure]*broken{}
	for i := range p.s.Jobs {
		v := &p.s.Jobs[i]
		var counted []failure
		for k := range v.Variants {
			x := &v.Variants[k]
			recipe := environment(x)
			if recipe == "" {
				continue
			}
			f := v.Refusals.Launch(m.v.ID, contract.VariantKeyOn(*x, m.v.Inventory.KindFor(x.Target)))
			if f.Kind != contract.RefusedSetup || !f.Recent(m.v.Worker(), p.now) || m.v.SetUp[recipe].After(f.At) {
				continue
			}
			key := failure{recipe, f.Reason}
			if slices.Contains(counted, key) {
				continue
			}
			counted = append(counted, key)
			b := ways[key]
			if b == nil {
				b = &broken{detail: f.Reason}
				ways[key] = b
			}
			b.jobs++
			b.last = later(b.last, f.At)
		}
	}
	var byRecipe map[string]*broken
	for key, b := range ways {
		if b.jobs < 2 {
			continue
		}
		if byRecipe == nil {
			byRecipe = map[string]*broken{}
		}
		if old := byRecipe[key.recipe]; old == nil || b.jobs > old.jobs ||
			b.jobs == old.jobs && (b.last.After(old.last) || b.last.Equal(old.last) && b.detail < old.detail) {
			byRecipe[key.recipe] = b
		}
	}
	if len(byRecipe) == 0 {
		return nil
	}
	for i := range m.v.Running {
		a := &m.v.Running[i]
		j := p.jobs[a.Ref.Job]
		if j == nil || !a.Prepare || a.Variant < 0 || a.Variant >= len(j.v.Variants) {
			continue
		}
		recipe := environment(&j.v.Variants[a.Variant])
		b := byRecipe[recipe]
		if b == nil {
			continue
		}
		if a.Launching {
			b.trying = b.trying || !a.Exited
		} else if a.StartedAt.Add(-a.RunBeforeReport).After(b.last) {
			delete(byRecipe, recipe) // a setup worked, though the queue restarted since
		}
	}
	return byRecipe
}

// breaks is what keeps r's job from being set up on m, or nil. Work someone
// waits on is not held up by what happened to other jobs.
func (m *machine) breaks(r *route) *broken {
	if b := m.broken[environment(r.v)]; b != nil && !urgent(r.j) && !r.v.Prepared(isPrivate(r.j.v, r.v), m.v) {
		return b
	}
	return nil
}
