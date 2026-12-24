package core

import (
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// A cascade is a depth-first program. A frame enumerates one child or
// reverse edge, or applies one transition. Enumerate in reverse
// onto the stack: every consumer is selected against the same snapshot
// before the first one runs. A parent may have finished since the last
// time we walked its producer's edges.
type cascadeOp uint8

const (
	stopGrants cascadeOp = iota
	stopGrant
	cancelPiece
	cancelDependent
	resolveDependency
	inheritPiece
	pauseChild
	resumeChild
	settlePieces
	settleCancellation
	markUpstream
	priorityChild
	failResidentItems
	failResidentItem
	ackPipelineDeletion
)

type jobTask struct {
	ID                  string
	Attempt             int
	Op                  cascadeOp
	Children, Consumers bool
	Offset              uint64
}

func (t jobTask) advance(g *memoryGraph) {
	if t.Op == stopGrants {
		if n := g.nextAttempt(&t); n != 0 {
			g.push(t)
			g.push(jobTask{ID: t.ID, Op: stopGrant, Attempt: n})
		}
		return
	}
	if !t.Children && !t.Consumers {
		g.visit(t)
		return
	}
	j := g.view(t.ID)
	if j == nil {
		return
	}
	var id string
	if t.Children {
		if t.Offset >= uint64(len(j.Children)) {
			return
		}
		t.Offset++
		id = j.Children[len(j.Children)-int(t.Offset)]
	} else {
		if t.Op == cancelDependent && j.Parent != "" && !pipelineTask(j) {
			// A dependency always names a root. Piece selection is a
			// separate field, decided when the piece finishes.
			return
		}
		c := g.nextCandidate(&t, j)
		if c == nil {
			return
		}
		a := c.Spec.After
		switch t.Op {
		case cancelDependent:
			if a.Job == j.ID && !sharesEdge(g.view(c.Parent)) {
				id = c.ID
			}
		case resolveDependency:
			if !c.State.Terminal() && (a.Job == j.ID || j.Parent != "" && a.Job == j.Parent && a.Piece == j.Piece) {
				id = c.ID
			}
		}
	}
	if id != "" {
		g.push(jobTask{ID: id, Op: t.Op})
	}
	g.push(t)
}

// walk runs tasks to the end without recursing through the graph.
func (w *txn) walk(tasks ...jobTask) {
	outer := w.frontier == nil
	if outer {
		w.frontier = &[]jobTask{}
	}
	for i := len(tasks) - 1; i >= 0; i-- {
		*w.frontier = append(*w.frontier, tasks[i])
	}
	if !outer {
		return
	}
	defer func() { w.frontier = nil }()
	g := memoryGraph{txn: w}
	for len(*w.frontier) != 0 {
		n := len(*w.frontier) - 1
		t := (*w.frontier)[n]
		*w.frontier = (*w.frontier)[:n]
		if t.advance(&g); w.lookupErr != nil {
			return
		}
	}
}

func (w *txn) walkPieces(j *store.Job, op cascadeOp) {
	if len(j.Children) > 0 {
		w.walk(jobTask{ID: j.ID, Op: op, Children: true})
	}
}

// A direct retry is read-only. Indirect cancellation takes a writable
// copy even if the job is already stopping. A later visit can supply the
// upstream diagnostic after the family's terminal settlement.
func (w *txn) visit(t jobTask) {
	q := w.q
	j := w.view(t.ID)
	if j == nil {
		return
	}
	switch t.Op {
	case stopGrant:
		id := store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: t.Attempt})
		q.cancelAttempt(w, w.attempt(id))
	case cancelDependent:
		q.cancel(w, w.job(t.ID), upstreamCancelled)
	case cancelPiece:
		if !j.State.Terminal() {
			q.cancel(w, w.job(t.ID), parentCancelled)
		}
	case resolveDependency:
		q.resolve(w, t.ID)
	case inheritPiece:
		if !j.State.Terminal() {
			p := w.view(j.Parent)
			q.inherit(w, w.job(t.ID), p)
		}
	case priorityChild:
		if !j.State.Terminal() {
			w.setPriority(w.job(t.ID), w.view(j.Parent).Priority)
		}
	case pauseChild:
		q.pausePiece(w, w.view(j.Parent), t.ID)
	case resumeChild:
		q.resumePiece(w, w.view(j.Parent), t.ID)
	case settleCancellation:
		q.settleCancel(w, w.job(t.ID))
	case markUpstream:
		w.job(t.ID).Diagnostic = "upstream_cancelled"
	case settlePieces:
		q.settleParent(w, t.ID)
	}
}

type memoryGraph struct {
	*txn
	candidates []string
	grants     map[string][]string
}

func (g *memoryGraph) push(t jobTask) { *g.frontier = append(*g.frontier, t) }

func (g *memoryGraph) nextAttempt(t *jobTask) int {
	if g.grants == nil {
		g.grants = make(map[string][]string)
		for id, a := range g.q.attempts {
			g.grants[a.Ref.Job] = append(g.grants[a.Ref.Job], id)
		}
	}
	ids := g.grants[t.ID]
	if t.Offset == 0 {
		slices.Sort(ids)
	}
	if t.Offset == uint64(len(ids)) {
		return 0
	}
	t.Offset++
	return g.q.attempts[ids[t.Offset-1]].Ref.Attempt
}

func (g *memoryGraph) nextCandidate(t *jobTask, j *store.Job) *store.Job {
	if t.Offset == 0 {
		g.candidates = g.candidates[:0]
		add := func(id string, c *store.Job) {
			if a := c.Spec.After; a != nil && (a.Job == j.ID || j.Parent != "" && a.Job == j.Parent) {
				g.candidates = append(g.candidates, id)
			}
		}
		for id, c := range g.q.jobs {
			add(id, c)
		}
		if t.Op == resolveDependency {
			for id, c := range g.jobs {
				if g.q.jobs[id] == nil {
					add(id, c)
				}
			}
		}
		slices.Sort(g.candidates)
	}
	if t.Offset == uint64(len(g.candidates)) {
		return nil
	}
	t.Offset++
	return g.view(g.candidates[len(g.candidates)-int(t.Offset)])
}

func sharesEdge(p *store.Job) bool {
	return p != nil && p.Spec.FanOut != nil && !p.State.Terminal()
}
