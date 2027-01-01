package core

import (
	"maps"
	"strconv"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// viewCopies tells the planner of each running job that has a copy.
func (q *Queue) viewCopies(s *contract.Snapshot) {
	var held map[string]map[string]bool
	for i := range s.Jobs {
		v := &s.Jobs[i]
		if v.Running == nil || v.Running.CanMove != contract.MoveProgram {
			continue
		}
		j, a := q.jobs[v.ID], q.attempts[store.AttemptID(v.Running.Ref)]
		if j == nil || a == nil || a.EndedAt != nil || a.ExpiredAt != nil || !j.Checkpoint.Whole() || j.Checkpoint.Attempt != a.Ref.Attempt {
			continue
		}
		if held == nil {
			held = map[string]map[string]bool{}
			for i := range s.Machines {
				m := &s.Machines[i]
				held[m.ID] = map[string]bool{}
				for _, key := range m.Cached {
					held[m.ID][key] = true
				}
			}
		}
		v.Copy = &contract.JobCopy{Standby: q.plan.Standby[v.ID], Missing: map[string]int64{}, Takeover: q.checkinHints.notices(a.Machine)}
		for i := range s.Machines {
			m := &s.Machines[i]
			if m.ID == a.Machine {
				continue
			}
			n := int64(0)
			for _, f := range j.Checkpoint.Files {
				if !held[m.ID][contract.FileKey(f)] {
					n += f.SizeBytes
				}
			}
			v.Copy.Missing[m.ID] = n
		}
	}
}

// standby has the machine where each copied job would go on fetch its copies
// as they are made, so that little is left to fetch when it has to. A waiting
// job's inputs go first. It returns that machine for each file.
func (q *Queue) standby(s contract.Snapshot, p *contract.Plan) (at map[string]string) {
	if len(p.Standby) == 0 && len(q.plan.Standby) == 0 {
		return nil
	}
	for i := range s.Jobs {
		v := &s.Jobs[i]
		best := p.Standby[v.ID]
		// The result can still be lost after the guest exits. Remember
		// where its current copy was headed without asking for a fetch.
		if best == "" && v.Running != nil && v.Running.Exited {
			previous := q.plan.Standby[v.ID]
			save := q.jobs[v.ID].Checkpoint
			if previous != "" && save == q.standbySaves[v.ID] && save.Whole() && save.Attempt == v.Running.Ref.Attempt {
				if p.Standby == nil {
					p.Standby = map[string]string{}
				}
				p.Standby[v.ID] = previous
			}
		}
		if best == "" || v.Copy == nil {
			continue
		}
		if at == nil {
			at, p.Prefetch = map[string]string{}, maps.Clone(p.Prefetch)
		}
		save := q.jobs[v.ID].Checkpoint
		for _, f := range save.Files {
			at[f.SHA256] = best
		}
		if v.Copy.Missing[best] > 0 && p.Prefetch[best] == "" {
			if p.Prefetch == nil {
				p.Prefetch = map[string]string{}
			}
			p.Prefetch[best] = v.ID + standbyMark + strconv.FormatInt(save.Generation, 10)
		}
	}
	return at
}

// standbyMark sets a copied job's ID apart from the number of its copy.
const standbyMark = "@"

// standbyInputs is what a machine standing by for a copied job fetches.
func standbyInputs(spec contract.Spec, dep *contract.DependencyState, save *store.Checkpoint) contract.PrefetchInputs {
	in := launchInputs(spec, dep)
	if in.Inputs == nil {
		in.Inputs = contract.FileManifest{}
	}
	for name, f := range save.Files {
		in.Inputs[standbyMark+name] = f
	}
	return in
}

func standbyJob(hint string) (id string, standing bool) {
	id, _, standing = strings.Cut(hint, standbyMark)
	return id, standing
}
