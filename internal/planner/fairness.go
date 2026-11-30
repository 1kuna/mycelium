package planner

import (
	"cmp"
	"container/heap"
	"slices"
)

type projectKey struct {
	tier    Tier
	project string
}

type projectQueue struct {
	work   []*pending
	starts int
}

type fairQueue []*projectQueue

func nextBuild(jobs []Job) string {
	switch len(jobs) {
	case 0:
		return ""
	case 1:
		return jobs[0].ID
	}
	work := make([]*pending, 0, len(jobs))
	for _, j := range jobs {
		work = append(work, &pending{job: j})
	}
	return order(work).next().job.ID
}

func order(work []*pending) *fairQueue {
	projects := make(map[projectKey][]*pending)
	for _, w := range work {
		k := projectKey{w.job.Tier, w.job.Project}
		projects[k] = append(projects[k], w)
	}
	queue := make(fairQueue, 0, len(projects))
	for _, group := range projects {
		slices.SortFunc(group, func(a, b *pending) int {
			return cmp.Or(prefer(a.job.Continuation, b.job.Continuation),
				prefer(!a.job.Deadline.IsZero(), !b.job.Deadline.IsZero()), a.job.Deadline.Compare(b.job.Deadline),
				cmp.Compare(b.job.Front, a.job.Front),
				a.job.QueuedAt.Compare(b.job.QueuedAt), cmp.Compare(a.job.ID, b.job.ID))
		})
		queue = append(queue, &projectQueue{work: group})
	}
	heap.Init(&queue)
	return &queue
}

func (q fairQueue) Len() int { return len(q) }
func (q fairQueue) Less(i, j int) bool {
	a, b := q[i].work[0].job, q[j].work[0].job
	return cmp.Or(cmp.Compare(b.Tier, a.Tier),
		cmp.Compare(a.Fairness+q[i].starts, b.Fairness+q[j].starts),
		a.QueuedAt.Compare(b.QueuedAt), cmp.Compare(a.ID, b.ID)) < 0
}
func (q fairQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *fairQueue) Push(x any)   { *q = append(*q, x.(*projectQueue)) }
func (q *fairQueue) Pop() any {
	groups := *q
	last := len(groups) - 1
	g := groups[last]
	groups[last] = nil
	*q = groups[:last]
	return g
}

func (q *fairQueue) next() *pending { return (*q)[0].work[0] }

func (q *fairQueue) advance(started bool) {
	g := (*q)[0]
	if started {
		g.starts++
	}
	g.work = g.work[1:]
	if len(g.work) == 0 {
		heap.Remove(q, 0)
	} else {
		heap.Fix(q, 0)
	}
}
