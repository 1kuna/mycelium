package core

import (
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// Both stores execute this depth-first program. A frame enumerates one
// child or reverse edge, or applies one transition. Enumerate in reverse
// onto the stack: every consumer is selected against the same snapshot
// before the first one runs. A parent may have finished since the last
// time we walked its producer's edges.
type cascadeOp uint8

const (
	controlRoot cascadeOp = iota
	stopGrants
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
	Resident            string `json:",omitempty"`
	Attempt             int
	Op                  cascadeOp
	Children, Consumers bool
	Last                bool
	Offset              uint64
}

type cascadeGraph interface {
	jobView(string) (*store.Job, error)
	// Candidates in descending ID order, including every registered
	// piece. The walk decides whether the piece still shares a live edge.
	nextCandidate(*jobTask, *store.Job) (*store.Job, error)
	nextAttempt(*jobTask) (int, error)
	transition(jobTask) error
	push(jobTask) error
}

func (t jobTask) advance(g cascadeGraph) error {
	if t.Op == stopGrants {
		n, err := g.nextAttempt(&t)
		if err != nil || n == 0 {
			return err
		}
		if err := g.push(t); err != nil {
			return err
		}
		return g.push(jobTask{ID: t.ID, Op: stopGrant, Attempt: n})
	}
	if !t.Children && !t.Consumers {
		return g.transition(t)
	}
	j, err := g.jobView(t.ID)
	if err != nil || j == nil {
		return err
	}
	var id string
	if t.Children {
		if t.Offset >= uint64(len(j.Children)) {
			return nil
		}
		t.Offset++
		id = j.Children[len(j.Children)-int(t.Offset)]
	} else {
		if t.Last || t.Op == cancelDependent && j.Parent != "" && !pipelineTask(j) {
			// A dependency always names a root. Piece selection is a
			// separate field, decided when the piece finishes.
			return nil
		}
		c, err := g.nextCandidate(&t, j)
		if err != nil || c == nil {
			return err
		}
		a := c.Spec.After
		switch t.Op {
		case cancelDependent:
			if a.Job == j.ID {
				parent, err := g.jobView(c.Parent)
				if err != nil {
					return err
				}
				if !sharesEdge(parent) {
					id = c.ID
				}
			}
		case resolveDependency:
			if !c.State.Terminal() && (a.Job == j.ID || j.Parent != "" && a.Job == j.Parent && a.Piece == j.Piece) {
				id = c.ID
			}
		}
	}
	if id != "" {
		if err := g.push(jobTask{ID: id, Op: t.Op}); err != nil {
			return err
		}
	}
	return g.push(t)
}

// A detached step records the same continuation a standalone transaction
// drains immediately. Neither traversal recurses through the graph.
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
		if err := t.advance(&g); err != nil {
			w.lookupErr = err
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

func (g *memoryGraph) push(t jobTask) error {
	*g.frontier = append(*g.frontier, t)
	return nil
}

func (g *memoryGraph) jobView(id string) (*store.Job, error) {
	return g.view(id), nil
}

func (g *memoryGraph) transition(t jobTask) error {
	g.visit(t)
	return g.lookupErr
}

func (g *memoryGraph) nextAttempt(t *jobTask) (int, error) {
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
		return 0, nil
	}
	t.Offset++
	return g.q.attempts[ids[t.Offset-1]].Ref.Attempt, nil
}

func (g *memoryGraph) nextCandidate(t *jobTask, j *store.Job) (*store.Job, error) {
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
		return nil, nil
	}
	t.Offset++
	return g.view(g.candidates[len(g.candidates)-int(t.Offset)]), nil
}

func sharesEdge(p *store.Job) bool {
	return p != nil && p.Spec.FanOut != nil && !p.State.Terminal()
}
