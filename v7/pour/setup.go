package pour

import (
	"slices"
	"time"

	"mycelium/v7/contract"
)

// broken paces repeated setup failures for one recipe or a machine.
type broken struct {
	detail string
	last   time.Time // the latest failure
	jobs   int
	trying bool // a job is finding out now whether it works again
}

// soloRecipe lets an older refusal identify the recipe only when the
// variant has exactly one. A legacy refusal with sidecars can be ambiguous.
func soloRecipe(v contract.Variant) string {
	if v.Environment == nil && len(v.SidecarEnvironments) == 1 {
		return v.SidecarEnvironments[0].Key
	}
	if v.Environment != nil && len(v.SidecarEnvironments) == 0 {
		return v.Environment.Key
	}
	return ""
}

func (p *pass) brokenSetups(m *machine) {
	type failure struct{ recipe, reason string }
	type across struct {
		broken
		recipes map[string]bool
		lastJob int
	}
	ways := map[failure]*broken{}
	wide := map[string]*across{}
	var lastSuccess time.Time
	for _, at := range m.v.SetUp {
		lastSuccess = later(lastSuccess, at)
	}
	for i := range m.v.Running {
		a := &m.v.Running[i]
		j := p.jobs[a.Ref.Job]
		if a.Prepare && !a.Launching && j != nil && a.Variant >= 0 && a.Variant < len(j.v.Variants) && j.v.Variants[a.Variant].HasEnvironment() {
			lastSuccess = later(lastSuccess, a.StartedAt.Add(-a.RunBeforeReport))
		}
	}
	for i := range p.s.Jobs {
		v := &p.s.Jobs[i]
		if len(v.Refusals) == 0 {
			continue
		}
		var counted []failure
		for k := range v.Variants {
			x := v.Variants[k]
			f := v.Refusals.Launch(m.v.ID, contract.VariantKeyOn(x, m.v.Inventory.KindFor(x.Target)))
			if f.Kind != contract.RefusedSetup || !f.Recent(m.v.Worker(), p.now) {
				continue
			}
			recipe := f.Recipe
			if recipe == "" {
				recipe = soloRecipe(x.ForInventory(m.v.Inventory))
			}
			if recipe == "" || m.v.SetUp[recipe].After(f.At) {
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
			if lastSuccess.After(f.At) || p.setupFailedElsewhere(v, x, f, recipe) {
				continue
			}
			w := wide[f.Reason]
			if w == nil {
				w = &across{broken: broken{detail: f.Reason}, recipes: map[string]bool{}, lastJob: -1}
				wide[f.Reason] = w
			}
			w.recipes[recipe] = true
			w.last = later(w.last, f.At)
			if w.lastJob != i {
				w.jobs++
				w.lastJob = i
			}
		}
	}
	for key, b := range ways {
		if b.jobs < 2 {
			continue
		}
		if m.broken == nil {
			m.broken = map[string]*broken{}
		}
		if b.stronger(m.broken[key.recipe]) {
			m.broken[key.recipe] = b
		}
	}
	for _, w := range wide {
		// One broken recipe or a pair of them is weak evidence about the machine.
		if w.jobs >= 3 && len(w.recipes) >= 3 && w.stronger(m.brokenMachine) {
			m.brokenMachine = &w.broken
		}
	}
	if m.brokenMachine == nil && len(m.broken) == 0 {
		return
	}
	for _, key := range m.build.active {
		if b := m.broken[key]; b != nil {
			b.trying = true
		}
	}
	if b := m.brokenMachine; b != nil {
		b.trying = len(m.build.active) > 0
	}
	for i := range m.v.Running {
		a := &m.v.Running[i]
		j := p.jobs[a.Ref.Job]
		if j == nil || !a.Prepare || a.Variant < 0 || a.Variant >= len(j.v.Variants) {
			continue
		}
		v := j.v.Variants[a.Variant].ForInventory(m.v.Inventory)
		recipe := soloRecipe(v)
		if a.Launching {
			if !a.Exited && v.HasEnvironment() {
				if b := m.brokenMachine; b != nil {
					b.trying = true
				}
				eachRecipe(&v, func(r *contract.EnvironmentRecipe) {
					if b := m.broken[r.Key]; b != nil {
						b.trying = true
					}
				})
			}
		} else if b := m.broken[recipe]; b != nil && a.StartedAt.Add(-a.RunBeforeReport).After(b.last) {
			delete(m.broken, recipe) // a setup worked, though the queue restarted since
		}
	}
}

// The same recipe failing the same way on a peer is evidence about the
// recipe or a shared dependency. It cannot establish a machine-wide hold.
func (p *pass) setupFailedElsewhere(j *contract.JobView, v contract.Variant, local contract.Refusal, recipe string) bool {
	for _, refusal := range j.Refusals {
		if refusal.Machine == local.Machine || refusal.Kind != contract.RefusedSetup || refusal.Reason != local.Reason ||
			refusal.Recipe != "" && refusal.Recipe != recipe {
			continue
		}
		for i := range p.s.Machines {
			peer := &p.s.Machines[i]
			if peer.ID != refusal.Machine || !refusal.Recent(peer.Worker(), p.now) || peer.SetUp[recipe].After(refusal.At) {
				continue
			}
			if refusal.Recipe == recipe || refusal.Variant == contract.VariantKeyOn(v, peer.Inventory.KindFor(v.Target)) &&
				soloRecipe(v.ForInventory(peer.Inventory)) == recipe {
				return true
			}
		}
	}
	return false
}

func (b *broken) stronger(old *broken) bool {
	return old == nil || b.jobs > old.jobs ||
		b.jobs == old.jobs && (b.last.After(old.last) || b.last.Equal(old.last) && b.detail < old.detail)
}

func eachRecipe(v *contract.Variant, visit func(*contract.EnvironmentRecipe)) {
	if v.Environment != nil {
		visit(v.Environment)
	}
	for i := range v.SidecarEnvironments {
		visit(&v.SidecarEnvironments[i])
	}
}

// breaks is what keeps r from being set up, or nil. Work someone waits on
// can try regardless, and a recipe that's already ready needs no probe.
func (m *machine) breaks(r *route) *broken {
	if urgent(r.j) || m.brokenMachine == nil && len(m.broken) == 0 {
		return nil
	}
	private := isPrivate(r.j.v, r.v)
	var hold *broken
	eachRecipe(r.v, func(recipe *contract.EnvironmentRecipe) {
		if recipe.Key == "" || slices.Contains(m.v.Ready, recipe.Key) && r.v.ReusesRecipe(recipe, private, m.v) {
			return
		}
		b := m.broken[recipe.Key]
		if m.brokenMachine != nil {
			b = m.brokenMachine
		}
		if b != nil && (hold == nil || b.trying && !hold.trying || b.trying == hold.trying && b.last.After(hold.last)) {
			hold = b
		}
	})
	return hold
}
