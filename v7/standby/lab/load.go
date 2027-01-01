//go:build linux || darwin

package main

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/standby"
	"mycelium/v7/store"
)

// load is submitters and workers that remember every confirmation they got.
type load struct {
	nodes    []string // HTTP addresses
	key      string
	machines string // what their names begin with
	workers  int
	every    time.Duration // between a worker's check-ins
	submits  time.Duration // between submissions
	manifest int           // input files per submission
	runs     int           // check-ins a job runs for
	timeout  time.Duration
	client   *http.Client

	mu       sync.Mutex
	leader   string
	topTerm  uint64
	leads    map[uint64]string // which member answered in each term
	took     map[string][]time.Duration
	jobs     map[string]string // submission key to confirmed job ID
	sending  string            // the submission that waits for its confirmation
	doubled  map[string]bool   // jobs reported as started without one
	starts   map[string][]string
	accepted map[string]int // job to the attempt whose result was confirmed
	wrong    []string
	lastGood time.Time     // last confirmed submission
	gap      time.Duration // longest time between two
	stop     chan struct{}
	paused   bool // no new submissions
	probes   int
	checked  atomic.Int64 // when the queue last answered a check, in Unix nanoseconds
	late     int          // results confirmed by a check-in after their own reply was lost
	exchange atomic.Uint64
	wg       sync.WaitGroup
}

func newLoad(nodes []string) *load {
	return &load{nodes: nodes, machines: "w", key: strconv.FormatInt(time.Now().UnixNano(), 36), leader: nodes[0], took: map[string][]time.Duration{}, jobs: map[string]string{}, doubled: map[string]bool{}, starts: map[string][]string{},
		accepted: map[string]int{}, leads: map[uint64]string{}, stop: make(chan struct{}), lastGood: time.Now(), timeout: 2 * time.Second, runs: 3,
		client: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64, ResponseHeaderTimeout: 30 * time.Second}}}
}

func (l *load) say(format string, args ...any) {
	l.mu.Lock()
	l.wrong = append(l.wrong, fmt.Sprintf(format, args...))
	l.mu.Unlock()
	log.Printf("WRONG "+format, args...)
}

// tell shows what the queue knows of a job, and what this side saw.
func (l *load) tell(id string) {
	var j, ledger json.RawMessage
	l.call("job", "GET /api/jobs/"+id+"?view=status", nil, &j)
	l.call("job", "GET /api/jobs/"+id+"/ledger", nil, &ledger)
	l.mu.Lock()
	defer l.mu.Unlock()
	log.Printf("JOB %s seen starts %v accepted %d\n  %.700s\n  ledger %.1500s", id, l.starts[id], l.accepted[id], j, ledger)
}

// answered notes who ran the queue in a term, when known was the newest one that
// had answered before the question. A plain queue has none.
func (l *load) answered(kind, at string, term, known uint64) {
	l.mu.Lock()
	l.topTerm = max(l.topTerm, term)
	first := cmp.Or(l.leads[term], at)
	if term != 0 {
		l.leads[term] = first
	}
	l.mu.Unlock()
	if term < known {
		l.say("%s: %s answered in term %d after term %d had answered", kind, at, term, known)
	}
	if term != 0 && first != at {
		l.say("%s: %s and %s both answered in term %d", kind, first, at, term)
	}
}

var errStopped = errors.New("stopped")

type refused struct {
	status int
	body   string
}

func (r refused) Error() string { return fmt.Sprintf("%d %s", r.status, r.body) }

// call asks the last known leader, then the others, until one answers.
func (l *load) call(kind, route string, in, out any) error {
	method, path, _ := strings.Cut(route, " ")
	raw, _ := json.Marshal(in)
	start := time.Now()
	for try := 0; ; try++ {
		select {
		case <-l.stop:
			return errStopped
		default:
		}
		l.mu.Lock()
		at, known := l.leader, l.topTerm
		l.mu.Unlock()
		term, err := l.once(at, method, path, raw, out)
		var no refused
		if err == nil || errors.As(err, &no) && no.status != http.StatusMisdirectedRequest && no.status < 500 {
			l.mu.Lock()
			l.took[kind] = append(l.took[kind], time.Since(start))
			l.mu.Unlock()
			l.answered(kind, at, term, known)
			return err
		}
		l.mu.Lock()
		if l.leader == at {
			l.leader = l.nodes[(slices.Index(l.nodes, at)+1)%len(l.nodes)]
		}
		l.mu.Unlock()
		if try%len(l.nodes) == len(l.nodes)-1 {
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func (l *load) once(at, method, path string, raw []byte, out any) (uint64, error) {
	req, err := http.NewRequest(method, "http://"+at+path, bytes.NewReader(raw))
	if err != nil {
		return 0, err
	}
	c := *l.client
	c.Timeout = l.timeout
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	if strings.HasSuffix(path, "/checkin") {
		req.Header.Set(contract.CheckinDeliveryHeader, fmt.Sprintf("%s/%d", l.key, l.exchange.Add(1)))
	}
	req.Header.Set(contract.WorkerProtocolHeader, contract.WorkerProtocol)
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}
	term, _ := strconv.ParseUint(resp.Header.Get(standby.TermHeader), 10, 64)
	if resp.StatusCode != 200 {
		return term, refused{resp.StatusCode, string(b[:min(len(b), 300)])}
	}
	if out == nil {
		return term, nil
	}
	return term, json.Unmarshal(b, out)
}

func (l *load) run() {
	for w := range l.workers {
		l.wg.Go(func() { l.worker(fmt.Sprintf("%s%02d", l.machines, w)) })
	}
	l.wg.Go(l.submitter)
	l.wg.Go(func() {
		for l.sleep(2 * time.Second) {
			l.call("status", contract.RouteStatus, nil, nil)
		}
	})
}

// probe keeps asking one node alone, however long it takes to answer, so a
// deposed leader that still talks is heard.
func (l *load) probe(at string) {
	c := &http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 4}}
	for l.sleep(10 * time.Millisecond) {
		l.mu.Lock()
		known := l.topTerm
		l.mu.Unlock()
		req, _ := http.NewRequest("GET", "http://"+at+"/api/ping", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := c.Do(req)
		if err != nil {
			continue
		}
		resp.Body.Close()
		term, _ := strconv.ParseUint(resp.Header.Get(standby.TermHeader), 10, 64)
		if resp.StatusCode != 200 || term == 0 {
			continue
		}
		l.answered("probe", at, term, known)
		l.mu.Lock()
		l.probes++
		l.mu.Unlock()
	}
}

func (l *load) stopped() bool {
	select {
	case <-l.stop:
		return true
	default:
		return false
	}
}

func (l *load) sleep(d time.Duration) bool {
	select {
	case <-l.stop:
		return false
	case <-time.After(d):
		return true
	}
}

func spec(key string) map[string]any {
	return map[string]any{"name": "lab", "project": "lab", "submission_key": key,
		"run": map[string]any{"command": []string{"true", key}}, "needs": map[string]any{"platform": map[string]any{"required": []string{"cpu"}}, "memory_gb": 0.1}}
}

func (l *load) submitter() {
	for i := 0; l.sleep(l.submits); i++ {
		l.mu.Lock()
		paused := l.paused
		l.mu.Unlock()
		if paused {
			continue
		}
		key := fmt.Sprintf("%s-%d", l.key, i)
		l.mu.Lock()
		l.sending = key
		l.mu.Unlock()
		var j contract.Job
		if err := l.call("submit", contract.RouteSubmit, spec(key), &j); err != nil {
			if !errors.Is(err, errStopped) {
				l.say("submit: %v", err)
				return
			}
			continue
		}
		l.mu.Lock()
		l.jobs[key], l.sending = j.ID, ""
		l.gap = max(l.gap, time.Since(l.lastGood))
		l.lastGood = time.Now()
		l.mu.Unlock()
	}
}

// awaitSubmissions proves that new decisions are being confirmed after a fault.
func (l *load) awaitSubmissions(within time.Duration) bool {
	l.mu.Lock()
	n := len(l.jobs)
	l.mu.Unlock()
	for start := time.Now(); time.Since(start) < within; time.Sleep(20 * time.Millisecond) {
		l.mu.Lock()
		more := len(l.jobs) > n+3
		l.mu.Unlock()
		if more {
			return true
		}
	}
	return false
}

type run struct {
	ref     contract.AttemptRef
	started time.Time
	left    int
	sent    bool // the queue has ended it, but its confirmation was lost
	asked   int  // check-ins answered since
}

func (l *load) worker(id string) {
	inv := contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}}, LogicalCPUs: 64, RAMBytes: 256 << 30, Fingerprint: "fp", Sandbox: []string{"bwrap"}}
	held := map[contract.AttemptRef]*run{}
	time.Sleep(rand.N(l.every))
	for l.sleep(l.every) {
		c := contract.Checkin{Machine: id, Session: id + "-" + l.key, Inventory: &inv, SupportsSharedHost: true, Attempts: []contract.AttemptReport{},
			Sample: contract.Sample{At: time.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 250<<30 + rand.Uint64N(1<<30)}}, FreeCPUs: 60}}
		for _, h := range held {
			if h.sent {
				c.Attempts = append(c.Attempts, contract.AttemptReport{Ref: h.ref, Phase: contract.PhaseExited, Started: true, StartedAt: &h.started})
				continue
			}
			c.Attempts = append(c.Attempts, contract.AttemptReport{Ref: h.ref, Phase: contract.PhaseRunning, Started: true, StartedAt: &h.started, LiveTree: true})
		}
		var out contract.CheckinReply
		if err := l.call("checkin", contract.RouteCheckin, c, &out); err != nil {
			if !errors.Is(err, errStopped) {
				l.say("check-in: %v", err)
				return
			}
			continue
		}
		for _, d := range out.Directives {
			// As a real worker does, take the check-in's word for a result whose
			// own confirmation was lost.
			if h := held[d.Ref]; h != nil && h.sent && d.Action == contract.ActRelease {
				if !d.ResultAccepted {
					l.say("result of %v lost: the queue let it go without one", d.Ref)
					l.tell(d.Ref.Job)
				} else {
					l.mu.Lock()
					l.accepted[d.Ref.Job] = d.Ref.Attempt
					l.late++
					l.mu.Unlock()
				}
				delete(held, d.Ref)
			}
			if d.Action == contract.ActStart && held[d.Ref] == nil {
				l.mu.Lock()
				before := l.starts[d.Ref.Job]
				l.starts[d.Ref.Job] = append(before, fmt.Sprintf("%s#%d", id, d.Ref.Attempt))
				_, done := l.accepted[d.Ref.Job]
				l.mu.Unlock()
				if len(before) != 0 || done {
					l.say("%s started on %s as attempt %d after %v", d.Ref.Job, id, d.Ref.Attempt, before)
				}
				held[d.Ref] = &run{ref: d.Ref, started: time.Now(), left: 1 + rand.IntN(l.runs*2)}
			}
		}
		for ref, h := range held {
			if h.sent {
				if h.asked++; h.asked == 20 {
					l.say("result of %v never settled", ref)
					l.tell(ref.Job)
					delete(held, ref)
				}
				continue
			}
			if h.left--; h.left > 0 {
				continue
			}
			code := 0
			err := l.call("complete", contract.RouteComplete, contract.AttemptResult{Ref: ref, Machine: id, Session: c.Session, Success: true, StartedAt: &h.started,
				ExitCode: &code, Released: true, Run: time.Since(h.started)}, nil)
			if err != nil {
				var no refused
				if errors.As(err, &no) && strings.Contains(no.Error(), contract.CodeRequestStale) {
					h.sent = true
				} else if !errors.Is(err, errStopped) {
					l.say("result of %v refused: %v", ref, err)
					l.tell(ref.Job)
					delete(held, ref)
				}
				continue
			}
			l.mu.Lock()
			l.accepted[ref.Job] = ref.Attempt
			l.mu.Unlock()
			delete(held, ref)
		}
	}
}

// unconfirmed lists the started jobs that no submission was told of, and the
// submission that could still be.
func (l *load) unconfirmed() (jobs map[string]bool, sending string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	jobs = map[string]bool{}
	for id := range l.starts {
		jobs[id] = !l.doubled[id]
	}
	for _, id := range l.jobs {
		delete(jobs, id)
	}
	maps.DeleteFunc(jobs, func(_ string, is bool) bool { return !is })
	return jobs, l.sending
}

// doubles reports submissions that the queue took twice: only one of the jobs
// is ever confirmed.
func (l *load) doubles() {
	was, sending := l.unconfirmed()
	if len(was) == 0 {
		return
	}
	for now := sending; now != "" && now == sending; { // its confirmation is on its way
		if !l.sleep(20 * time.Millisecond) {
			return
		}
		_, now = l.unconfirmed()
	}
	still, _ := l.unconfirmed()
	for id := range was {
		if !still[id] {
			continue
		}
		var j contract.Job
		if err := l.call("job", "GET /api/jobs/"+id, nil, &j); err != nil {
			if !errors.Is(err, errStopped) {
				l.say("started job %s: %v", id, err)
			}
			continue
		}
		if strings.HasPrefix(j.Spec.SubmissionKey, l.key+"-") { // or an earlier load ended before it heard
			l.say("job %s started, and submission %s was told of another", id, j.Spec.SubmissionKey)
			l.mu.Lock()
			l.doubled[id] = true
			l.mu.Unlock()
		}
	}
}

// check compares the queue with every confirmation given so far.
func (l *load) check() (jobs, results int) {
	l.doubles()
	l.mu.Lock()
	ids, accepted := map[string]string{}, map[string]int{}
	for k, id := range l.jobs {
		ids[k] = id
	}
	for id, a := range l.accepted {
		accepted[id] = a
	}
	l.mu.Unlock()
	seen := map[string]string{}
	var wg sync.WaitGroup
	room := make(chan struct{}, 16)
	for key, id := range ids {
		if other, twice := seen[id]; twice {
			l.say("submissions %s and %s share job %s", key, other, id)
		}
		seen[id] = key
		room <- struct{}{}
		wg.Go(func() {
			defer func() { <-room }()
			var j contract.Job
			if err := l.call("job", "GET /api/jobs/"+id+"?view=status", nil, &j); errors.Is(err, errStopped) {
				return
			} else if err != nil {
				l.say("confirmed job %s: %v", id, err)
				return
			}
			l.checked.Store(time.Now().UnixNano())
			// One that ran as an earlier load ended starts again under this one, whose
			// workers note each start.
			again := j.Starts > 1 && strings.HasPrefix(key, l.key+"-")
			if a, done := accepted[id]; done && (j.State != contract.StateSucceeded || j.Attempt != a || again) {
				l.say("confirmed result of %s attempt %d, now %s attempt %d starts %d", id, a, j.State, j.Attempt, j.Starts)
			}
		})
	}
	wg.Wait()
	return len(ids), len(accepted)
}

// repeat submits every confirmed job again, which must find that very job.
func (l *load) repeat() {
	l.mu.Lock()
	jobs := maps.Clone(l.jobs)
	l.mu.Unlock()
	var wg sync.WaitGroup
	room := make(chan struct{}, 16)
	for key, id := range jobs {
		room <- struct{}{}
		wg.Go(func() {
			defer func() { <-room }()
			var j contract.Job
			if err := l.call("submit", contract.RouteSubmit, spec(key), &j); err != nil || j.ID != id {
				l.say("submission %s was told of job %s, and now of %q: %v", key, id, j.ID, err)
			}
		})
	}
	wg.Wait()
}

// onceMain does so for all that watch noted, once no load runs any more.
func onceMain(fs *flag.FlagSet, args []string) error {
	nodes, file := fs.String("nodes", "", "HTTP addresses"), fs.String("seen", "", "watch's")
	fs.Parse(args)
	l := newLoad(strings.Split(*nodes, ","))
	raw, err := os.ReadFile(*file)
	if err == nil {
		err = json.Unmarshal(raw, &seen{l.jobs, l.accepted})
	}
	if err != nil {
		return err
	}
	jobs, results := l.check()
	l.repeat()
	if len(l.wrong) != 0 || jobs == 0 {
		return fmt.Errorf("WRONG: of %d confirmed jobs and %d results, %d are lost or contradicted", jobs, results, len(l.wrong))
	}
	fmt.Printf("each of the %d confirmed jobs is in the queue once, and so are %d results, wrong 0\n", jobs, results)
	return nil
}

// led counts the terms that members won, by their logs. Two in one term could both
// confirm work, however briefly.
func led(logs []string) (won int, err error) {
	by := map[string]string{} // group and term to member
	for _, path := range logs {
		raw, bad := os.ReadFile(path)
		err = errors.Join(err, bad)
		for line := range strings.Lines(string(raw)) {
			_, line, ok := strings.Cut(line, " LEADS term ")
			if !ok {
				continue
			}
			term, name, ok := strings.Cut(strings.TrimSpace(line), " as ")
			if !ok { // the power went as it was written
				continue
			}
			if was := by[term]; was != "" && was != name {
				err = errors.Join(err, fmt.Errorf("%s and %s both won term %s", was, name, term))
			}
			by[term] = name
		}
	}
	return len(by), err
}

// terms does so for logs that were fetched.
func terms(_ *flag.FlagSet, logs []string) error {
	won, err := led(logs)
	if err != nil {
		return fmt.Errorf("WRONG: %w", err)
	}
	fmt.Printf("%d terms were won, each by one member, wrong 0\n", won)
	return nil
}

// fold turns the log off and looks for everything confirmed in the database.
func (l *load) fold(dir string) error {
	q, _, err := openQueue(dir, nil, nil)
	if err != nil {
		return err
	}
	for _, id := range l.jobs {
		if _, failed := q.Queue.Job(context.Background(), id); failed != nil {
			err = errors.Join(err, fmt.Errorf("confirmed job %s: %w", id, failed))
		}
	}
	if err = errors.Join(err, q.Close()); err != nil {
		return err
	}
	db, err := store.Open(database(dir), contract.SystemClock{})
	if err != nil {
		return err
	}
	return errors.Join(db.Verify(context.Background()), db.Close())
}

func (l *load) report() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var b strings.Builder
	for _, k := range []string{"checkin", "submit", "complete", "status", "job"} {
		t := l.took[k]
		if len(t) == 0 {
			continue
		}
		slices.Sort(t)
		at := func(q float64) time.Duration { return t[int(q*float64(len(t)-1))].Round(10 * time.Microsecond) }
		fmt.Fprintf(&b, "  %-9s n=%-6d p50=%-9s p90=%-9s p99=%-9s max=%s\n", k, len(t), at(.5), at(.9), at(.99), at(1))
	}
	return b.String()
}

func (l *load) reset() {
	l.mu.Lock()
	l.took, l.gap, l.lastGood = map[string][]time.Duration{}, 0, time.Now()
	l.mu.Unlock()
}

// pause is the longest time without a confirmed submission since reset. It
// waits for the next one, since a longer pause may not be over.
func (l *load) pause() time.Duration {
	for asked := time.Now(); ; time.Sleep(20 * time.Millisecond) {
		l.mu.Lock()
		gap, last := max(l.gap, time.Since(l.lastGood)), l.lastGood
		if last.After(asked) {
			gap = l.gap
		}
		l.mu.Unlock()
		if last.After(asked) || time.Since(asked) > 5*time.Minute || l.stopped() {
			return gap
		}
	}
}

func loadMain(fs *flag.FlagSet, args []string) error {
	nodes, workers := fs.String("nodes", "", ""), fs.Int("workers", 20, "")
	d, warm := fs.Duration("for", time.Minute, ""), fs.Duration("warm", 10*time.Second, "")
	submits := fs.Duration("submits", 200*time.Millisecond, "")
	fs.Parse(args)
	l := newLoad(strings.Split(*nodes, ","))
	l.workers, l.every, l.submits, l.timeout = *workers, time.Second, *submits, 30*time.Second
	for _, at := range l.nodes { // never a real queue
		if s := get("http://" + at + "/lab/here"); s != "lab" {
			return fmt.Errorf("%s is not a lab node", at)
		}
	}
	l.run()
	time.Sleep(*warm)
	l.reset()
	time.Sleep(*d)
	r := l.report()
	jobs, results := l.check()
	if results == 0 {
		for _, id := range l.jobs {
			var j json.RawMessage
			l.call("job", "GET /api/jobs/"+id+"?view=status", nil, &j)
			fmt.Printf("why: %.1500s\n", j)
			break
		}
	}
	close(l.stop)
	l.wg.Wait()
	fmt.Printf("%s  confirmed jobs %d, results %d, wrong %d\n", r, jobs, results, len(l.wrong))
	if len(l.wrong) != 0 {
		os.Exit(1)
	}
	return nil
}

// seen is what an earlier watch had confirmed.
type seen struct {
	Jobs     map[string]string
	Accepted map[string]int
}

// watch loads members on machines of their own while someone else breaks them.
// A line on stdin names a fault that begins, and an empty one says that it's
// over. It then waits until work is confirmed again and checks everything. Once
// stdin is closed it checks a last time, and ends if the queue answers none of that for limit, or
// isn't through after ten times that.
func watch(fs *flag.FlagSet, args []string) error {
	nodes, workers := fs.String("nodes", "", "HTTP addresses"), fs.Int("workers", 20, "")
	limit := fs.Duration("limit", 3*time.Minute, "how long the last check may go without an answer once stdin is closed. It has ten times that in all")
	submits, file := fs.Duration("submits", 200*time.Millisecond, ""), fs.String("seen", "", "what was confirmed, kept from one watch to the next")
	fs.Parse(args)
	l := newLoad(strings.Split(*nodes, ","))
	l.machines = l.key + "-" // the queue knows those of an earlier watch, which end with it
	l.workers, l.every, l.submits = *workers, time.Second, *submits
	raw, err := os.ReadFile(*file)
	if err == nil {
		s := seen{l.jobs, l.accepted}
		err = json.Unmarshal(raw, &s)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, at := range l.nodes { // never a real queue
		if s := get("http://" + at + "/lab/here"); s != "lab" {
			return fmt.Errorf("%s is not a lab node", at)
		}
	}
	l.run()
	for _, at := range l.nodes { // two that answer as the queue at once show here first
		l.wg.Go(func() { l.probe(at) })
	}
	lines := make(chan string, 64)
	stop := sync.OnceFunc(func() { close(l.stop) })
	go func() {
		for in := bufio.NewScanner(os.Stdin); in.Scan(); {
			lines <- in.Text()
		}
		close(lines)
		closed := time.Now()
		for l.checked.Store(closed.UnixNano()); time.Since(time.Unix(0, l.checked.Load())) < *limit && time.Since(closed) < 10**limit; {
			time.Sleep(time.Second)
		}
		stop()
	}()
	name := ""
	for line := range lines {
		if line != "" {
			name = line
			l.reset()
			continue
		}
		pause := l.pause()
		jobs, results := l.check()
		if l.stopped() {
			break
		}
		fmt.Printf("%s %-28s pause %-9s checked %d jobs, %d results, wrong %d\n%s", time.Now().Format(time.TimeOnly), name, pause.Round(time.Millisecond), jobs, results, len(l.wrong), l.report())
	}
	l.mu.Lock()
	l.paused = true
	l.mu.Unlock()
	l.sleep(8 * time.Second)
	jobs, results := l.check()
	cut := l.stopped()
	stop()
	l.wg.Wait()
	fmt.Printf("%d jobs and %d results confirmed, wrong %d\n", jobs, results, len(l.wrong))
	if err = nil; cut {
		err = fmt.Errorf("NOT CHECKED: the queue gave no answer to the last check for %s, or took ten times that", *limit)
	}
	raw, bad := json.Marshal(seen{l.jobs, l.accepted})
	if bad == nil {
		bad = os.WriteFile(*file, raw, 0o600)
	}
	err = errors.Join(err, bad)
	if len(l.wrong) != 0 {
		err = errors.Join(err, errors.New("something confirmed is lost or contradicted"))
	}
	return err
}
