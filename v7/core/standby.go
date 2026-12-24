package core

import (
	"cmp"
	"maps"
	"slices"
	"strconv"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

// standby has the machine where each copied job would go on fetch its copies
// as they are made, so that little is left to fetch when it has to. It keeps
// to the machine that has most of them. A waiting job's inputs go first.
// It returns that machine for each file.
func (q *Queue) standby(s contract.Snapshot, p *contract.Plan) (at map[string]string) {
	var room map[string]uint64
	var held map[string]map[string]bool
	for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
		a := q.attempts[id]
		j := q.jobs[a.Ref.Job]
		if j == nil || a.EndedAt != nil || a.ExpiredAt != nil || a.CanMove != contract.MoveProgram || !copied(j) || j.Checkpoint.Attempt != a.Ref.Attempt {
			continue
		}
		if room == nil {
			room, held = map[string]uint64{}, map[string]map[string]bool{}
			for i := range s.Machines {
				m := &s.Machines[i]
				room[m.ID], held[m.ID] = plan.Room(m), map[string]bool{}
				for _, key := range m.Cached {
					held[m.ID][key] = true
				}
			}
			p.Prefetch = maps.Clone(p.Prefetch)
		}
		missing := func(m string) (n int64) {
			for _, f := range j.Checkpoint.Files {
				if !held[m][contract.FileKey(f)] {
					n += f.SizeBytes
				}
			}
			return n
		}
		var best string
		for i := range s.Machines {
			m := &s.Machines[i]
			lane, runs := m.Inventory.Lane(a.Target)
			if m.ID == a.Machine || !m.Fresh || m.Off != "" || !runs || !slices.Contains(lane.Sandbox, contract.SandboxMoves) || !m.Inventory.RetainsData(0) ||
				!q.policyAllows(j.Spec, m.ID) || room[m.ID] < a.Expected["ram"] ||
				slices.ContainsFunc(s.Jobs, func(v contract.JobView) bool { return v.ID == j.ID && v.PinnedOff(m.ID, "") }) {
				continue
			}
			if best == "" || cmp.Or(cmp.Compare(missing(m.ID), missing(best)), cmp.Compare(room[best], room[m.ID])) < 0 {
				best = m.ID
			}
		}
		if best == "" {
			continue
		}
		room[best] -= a.Expected["ram"]
		for _, f := range j.Checkpoint.Files {
			if at == nil {
				at = map[string]string{}
			}
			at[f.SHA256] = best
		}
		if missing(best) > 0 && p.Prefetch[best] == "" {
			if p.Prefetch == nil {
				p.Prefetch = map[string]string{}
			}
			p.Prefetch[best] = j.ID + standbyMark + strconv.FormatInt(j.Checkpoint.Generation, 10)
		}
	}
	return at
}

// standbyMark sets a copied job's ID apart from the number of its copy.
const standbyMark = "@"

// copied reports a job whose last save is the whole running program.
func copied(j *store.Job) bool { return j.Spec.SavesWhole() && j.Checkpoint.Whole() }

// standbyInputs is what a machine standing by for a copied job fetches.
func standbyInputs(j *store.Job) contract.PrefetchInputs {
	in := launchInputs(j.Spec, j.Dependency)
	in.Inputs = maps.Clone(in.Inputs)
	if in.Inputs == nil {
		in.Inputs = contract.FileManifest{}
	}
	for name, f := range j.Checkpoint.Files {
		in.Inputs[standbyMark+name] = f
	}
	return in
}

func standbyJob(hint string) (id string, standing bool) {
	id, _, standing = strings.Cut(hint, standbyMark)
	return id, standing
}
