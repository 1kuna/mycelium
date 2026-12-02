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

func nextDemand(jobs []Job) string {
	if len(jobs) < 2 {
		if len(jobs) == 1 {
			return jobs[0].ID
		}
		return ""
	}
	heads := make(map[projectKey]Job)
	for _, j := range jobs {
		key := projectKey{j.Tier, j.Project}
		if head, found := heads[key]; !found || compareProjectJobs(j, head) < 0 {
			heads[key] = j
		}
	}
	var best Job
	for _, head := range heads {
		if best.ID == "" || compareQueueHeads(head, best, 0, 0) < 0 {
			best = head
		}
	}
	return best.ID
}

// DemandOrder gives the successive winners when removing a demand does not
// debit its project. Release planning follows this order until custody changes.
func DemandOrder(jobs []Job) []string {
	work := make([]*pending, len(jobs))
	items := make([]pending, len(jobs))
	for i, j := range jobs {
		items[i].job = j
		work[i] = &items[i]
	}
	queue := order(work)
	ids := make([]string, 0, len(jobs))
	for queue.Len() > 0 {
		ids = append(ids, queue.next().job.ID)
		queue.advance(false)
	}
	return ids
}

// Precedes compares two demands before either one has reserved capacity.
func Precedes(a, b Job) bool {
	if a.Tier == b.Tier && a.Project == b.Project {
		return compareProjectJobs(a, b) < 0
	}
	return compareQueueHeads(a, b, 0, 0) < 0
}

func compareProjectJobs(a, b Job) int {
	return cmp.Or(prefer(a.ReleasedTurn, b.ReleasedTurn), compareMaintenanceResumes(a, b), prefer(a.Continuation, b.Continuation),
		prefer(!a.Deadline.IsZero(), !b.Deadline.IsZero()), a.Deadline.Compare(b.Deadline),
		cmp.Compare(b.Front, a.Front), prefer(a.Warm, b.Warm), a.QueuedAt.Compare(b.QueuedAt), cmp.Compare(a.ID, b.ID))
}

// compareQueueHeads orders projects: tier, then rank (MY-70). A released or
// maintenance turn breaks ties only within the same tier and rank.
func compareQueueHeads(a, b Job, aStarts, bStarts int) int {
	return cmp.Or(cmp.Compare(b.Tier, a.Tier), cmp.Compare(b.Rank, a.Rank),
		prefer(a.ReleasedTurn, b.ReleasedTurn), compareMaintenanceResumes(a, b),
		cmp.Compare(a.Fairness+float64(aStarts), b.Fairness+float64(bStarts)), prefer(a.Warm, b.Warm),
		a.QueuedAt.Compare(b.QueuedAt), cmp.Compare(a.ID, b.ID))
}

func compareMaintenanceResumes(a, b Job) int {
	if order := prefer(a.MaintenanceResume, b.MaintenanceResume); order != 0 {
		return order
	}
	if a.MaintenanceResume {
		return a.QueuedAt.Compare(b.QueuedAt)
	}
	return 0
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
			return compareProjectJobs(a.job, b.job)
		})
		queue = append(queue, &projectQueue{work: group})
	}
	heap.Init(&queue)
	return &queue
}

func (q fairQueue) Len() int { return len(q) }
func (q fairQueue) Less(i, j int) bool {
	a, b := q[i].work[0].job, q[j].work[0].job
	return compareQueueHeads(a, b, q[i].starts, q[j].starts) < 0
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
