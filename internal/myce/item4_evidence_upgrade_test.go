package myce

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/internal/scenario"
)

// With a disposable MYCE_ITEM4_DB root, seed and exercise can run in separate
// builds. reopen checks the resulting DB in the previous release and again in
// the candidate. The ordinary test runs seed and exercise on its own copy.
func TestItem4EvidenceUpgrade(t *testing.T) {
	root, mode := os.Getenv("MYCE_ITEM4_DB"), os.Getenv("MYCE_ITEM4_MODE")
	if root == "" {
		if mode != "" {
			t.Fatal("a separate phase requires MYCE_ITEM4_DB")
		}
		root = t.TempDir()
	}
	f := item4EvidenceFixture{
		t: t, root: root, clock: &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
		machine: machine("memory-fixture", "cpu"), ids: map[string]string{},
	}
	f.spec = Spec{Name: "retained-memory", Project: "fixture", SubmissionKey: "item4-seed"}
	f.spec.Run.Command = []string{"true"}
	f.spec.Needs.CPUCores = 1
	f.machine.MaxJobs = 1
	switch mode {
	case "", "seed":
		f.seed()
		if mode == "seed" {
			return
		}
	case "exercise", "reopen":
	default:
		t.Fatalf("unknown evidence phase %q", mode)
	}

	if mode == "reopen" {
		f.clock.Advance(3 * time.Second)
	}
	f.open()
	defer f.close()
	f.loadIdentity()
	f.checkRetained("[-0.25]")
	if mode == "reopen" {
		f.checkSeries([]float64{6, 8}, 10)
		var got Job
		f.call(http.MethodGet, "/api/jobs/"+f.first.ID, nil, &got)
		if got.State != "succeeded" || !got.ReleaseConfirmed {
			t.Fatalf("rollback lost the settled attempt: %s release=%t", got.State, got.ReleaseConfirmed)
		}
		return
	}
	t.Cleanup(f.compareTrace)

	f.report(4)
	before := f.readReasons(f.first.ID)
	if before.Detail.Hold == nil || before.Detail.Hold.Kind != "waiting_for_room" || before.Detail.Reason == "" {
		t.Fatalf("expected a measured memory wait: %+v hold=%+v", before.Detail, before.Detail.Hold)
	}
	f.reopen()
	f.report(4)
	after := f.readReasons(f.first.ID)
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("reopening changed the measured wait:\nbefore: %+v\n after: %+v", before, after)
	}

	first := f.start(f.first.ID, 6)
	f.complete(first, 8, false)
	f.advance()
	limited := f.start(f.submit("item4-limited", f.spec.Name).ID, 8)
	f.complete(limited, 10, true)
	f.checkSeries([]float64{6, 8}, 10)

	f.advance()
	stop := f.start(f.submit("item4-stop", "stop-memory").ID, 0)
	f.call(http.MethodPost, "/api/jobs/"+stop.ID+"/cancel", nil, nil)
	d := f.report(64, stop)
	if !slices.ContainsFunc(d.Attempts, func(a AttemptDirective) bool {
		return a.Execution == (Execution{ID: stop.ID, Attempt: stop.Attempt}) && a.Session == stop.Session && (a.Stop || a.Kill) && a.UserCancel
	}) {
		t.Fatalf("missing fenced stop: %+v", d.Attempts)
	}
	stopped := result(stop, false)
	stopped.Interrupted = true
	f.call(http.MethodPost, "/api/workers/complete", stopped, nil)
	var receipt Job
	f.call(http.MethodGet, "/api/jobs/"+stop.ID, nil, &receipt)
	if !receipt.ReleaseConfirmed {
		t.Fatalf("stop lost its release receipt: %s", receipt.State)
	}
	f.record("stop release", receipt.ReleaseConfirmed)

	f.advance()
	f.reopen()
	feedback := "[-0.25]"
	if os.Getenv("MYCE_ITEM4_CAPTURE") != "" {
		// Only the reference still appends calibration feedback.
		feedback = "[-0.25,-0]"
	}
	f.checkRetained(feedback)
	f.checkSeries([]float64{6, 8}, 10)
	f.start(f.submit("item4-next", f.spec.Name).ID, 20)
	paused := f.submit("item4-pause", "paused-memory")
	until := f.clock.Now().Add(time.Minute)
	f.call(http.MethodPost, "/api/jobs/"+paused.ID+"/pause", PauseJobRequest{Reason: "fixture pause", Until: &until}, nil)
	pause := f.readReasons(paused.ID)
	if pause.Detail.State != "paused" || pause.Detail.Hold == nil || pause.Detail.Hold.Expires == nil {
		t.Fatalf("pause did not produce an expiring reason: %+v", pause.Detail.Hold)
	}
	f.reopen()
	if after := f.readReasons(paused.ID); !reflect.DeepEqual(pause, after) {
		t.Fatalf("reopening changed paused attempt reason: before=%+v after=%+v", pause, after)
	}
}

const item4RatioKey = `{"Platform":"linux/cuda/discrete","Pool":"card","Level":"exact","From":"","Bucket":1}`
const item4FeedbackKey = `{"Platform":"","Pool":"","Family":"","Exact":""}`
const item4SharingKey = `{"Host":"fixture-sharing","Device":"fixture-device","Project":"fixture","Name":"retained-memory"}`

type item4EvidenceFixture struct {
	t       *testing.T
	root    string
	clock   *fakeClock
	queue   *Queue
	server  *httptest.Server
	client  scenario.Client
	spec    Spec
	machine Machine
	first   Job
	key     memoryEvidenceKey
	ids     map[string]string
	trace   bytes.Buffer
}

func (f *item4EvidenceFixture) open() {
	f.t.Helper()
	q, err := Open(filepath.Join(f.root, "queue.db"), filepath.Join(f.root, "checkpoints"), f.clock,
		WithCheckpointAvailability(func() bool { return true }),
		WithFileStore(filepath.Join(f.root, "files"), 1<<30, true))
	if err != nil {
		f.t.Fatal(err)
	}
	f.queue = q
	f.server = httptest.NewServer(API{Queue: q, Token: scenario.Token}.Handler())
	f.client = scenario.Client{URL: f.server.URL, HTTP: f.server.Client(), Token: scenario.Token}
}

func (f *item4EvidenceFixture) close() {
	f.t.Helper()
	f.server.Close()
	if err := f.queue.Close(); err != nil {
		f.t.Fatal(err)
	}
}

func (f *item4EvidenceFixture) reopen() {
	f.close()
	f.open()
}

func (f *item4EvidenceFixture) advance() {
	f.t.Helper()
	f.clock.Advance(time.Second)
	if err := f.queue.Tick(); err != nil {
		f.t.Fatal(err)
	}
}

func (f *item4EvidenceFixture) record(label string, v any) {
	if os.Getenv("MYCE_ITEM4_CAPTURE") == "" && os.Getenv("MYCE_ITEM4_COMPARE") == "" {
		return
	}
	line := f.encode([]any{f.clock.Now(), label, v})
	for id, key := range f.ids {
		line = strings.ReplaceAll(line, id, key)
	}
	f.trace.WriteString(line + "\n")
}

func (f *item4EvidenceFixture) compareTrace() {
	const name = "TestItem4EvidenceUpgrade.jsonl"
	if dir := os.Getenv("MYCE_ITEM4_CAPTURE"); dir != "" {
		if err := os.WriteFile(filepath.Join(dir, name), f.trace.Bytes(), 0600); err != nil {
			f.t.Error(err)
		}
	}
	if dir := os.Getenv("MYCE_ITEM4_COMPARE"); dir != "" {
		want, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			f.t.Fatal(err)
		}
		if !bytes.Equal(want, f.trace.Bytes()) {
			f.t.Fatalf("retained DB decisions differ from main\nmain:\n%s\ncandidate:\n%s", want, f.trace.Bytes())
		}
	}
}

func (f *item4EvidenceFixture) call(method, path string, request, response any) {
	f.t.Helper()
	if err := f.client.Call(f.t.Context(), method, path, request, response); err != nil {
		f.t.Fatal(method, path, err)
	}
}

func (f *item4EvidenceFixture) seed() {
	f.t.Helper()
	f.open()
	f.report(64)
	f.first = f.submit("item4-seed", f.spec.Name)
	f.loadIdentity()
	f.close()

	db, err := sql.Open("sqlite", filepath.Join(f.root, "queue.db"))
	if err != nil {
		f.t.Fatal(err)
	}
	defer db.Close()
	for _, r := range []struct{ kind, key, data string }{
		{"ratio", item4RatioKey, "[1.25]"},
		{"feedback", item4FeedbackKey, "[-0.25]"},
		{"exact", f.encode(f.key), `{"Peaks":[6],"Lower":0}`},
		{"family", f.encode(f.key.familyKey()), `{"Peaks":[6],"Lower":0}`},
		{"first", f.encode(f.key.platformKey()), "[6]"},
		{"projection", f.custodyRow(), `{"PeakGB":9,"Window":86400000000000}`},
	} {
		if _, err = db.Exec("INSERT INTO memory_evidence(kind,key,data) VALUES(?,?,?)", r.kind, r.key, []byte(r.data)); err != nil {
			f.t.Fatal(err)
		}
	}
	if _, err := db.Exec("INSERT INTO gpu_sharing_evidence(key,data) VALUES(?,?)", item4SharingKey,
		[]byte(`{"SoloSeconds":[2],"PairSeconds":6,"Exclusive":true}`)); err != nil {
		f.t.Fatal(err)
	}
}

func (f *item4EvidenceFixture) loadIdentity() {
	f.t.Helper()
	f.queue.mu.Lock()
	defer f.queue.mu.Unlock()
	for _, j := range f.queue.s.Jobs {
		if j.Spec.SubmissionKey == "item4-seed" {
			f.first = *j
			f.ids[j.ID] = j.Spec.SubmissionKey
			f.key = pooledEvidenceKey(j, f.queue.s.Machines[f.machine.ID])
			return
		}
	}
	f.t.Fatal("seed job missing from retained DB")
}

func (f *item4EvidenceFixture) encode(v any) string {
	f.t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		f.t.Fatal(err)
	}
	return string(b)
}

func (f *item4EvidenceFixture) custodyRow() string {
	return ownersRowPrefix + ownersKey(&f.machine, "ram").Family + "/ram"
}

func (f *item4EvidenceFixture) checkRetained(feedback string) {
	f.t.Helper()
	for _, r := range []struct{ kind, key, data string }{
		{"ratio", item4RatioKey, "[1.25]"},
		{"feedback", item4FeedbackKey, feedback},
		{"first", f.encode(f.key.platformKey()), "[6]"},
		{"projection", f.custodyRow(), `{"PeakGB":9,"Window":86400000000000}`},
	} {
		var raw []byte
		err := f.queue.db.QueryRow("SELECT data FROM memory_evidence WHERE kind=? AND key=?", r.kind, r.key).Scan(&raw)
		if err != nil || string(raw) != r.data {
			f.t.Fatalf("retained %s row = %s, want %s (%v)", r.kind, raw, r.data, err)
		}
	}
	f.queue.mu.Lock()
	defer f.queue.mu.Unlock()
	e := f.queue.currentMemoryEvidence()
	sharing := gpuSharingKey{Host: "fixture-sharing", Device: "fixture-device", Project: "fixture", Name: "retained-memory"}
	if e.owners[ownersKey(&f.machine, "ram")].PeakGB != 9 ||
		!e.gpuSharing[sharing].Exclusive {
		f.t.Fatal("live custody or GPU sharing did not load")
	}
}

func (f *item4EvidenceFixture) checkSeries(peaks []float64, lower float64) {
	f.t.Helper()
	for _, row := range []struct {
		kind  string
		key   memoryEvidenceKey
		lower float64
	}{{"exact", f.key, lower}, {"family", f.key.familyKey(), 0}} {
		var data []byte
		if err := f.queue.db.QueryRow("SELECT data FROM memory_evidence WHERE kind=? AND key=?", row.kind, f.encode(row.key)).Scan(&data); err != nil {
			f.t.Fatal(err)
		}
		var got memoryEvidenceSeries
		if err := json.Unmarshal(data, &got); err != nil || !slices.Equal(got.Peaks, peaks) || got.Lower != row.lower {
			f.t.Fatalf("%s series = %s, want peaks %v and lower %g (%v)", row.kind, data, peaks, row.lower, err)
		}
	}
}

func (f *item4EvidenceFixture) submit(key, name string) Job {
	f.t.Helper()
	s := f.spec
	s.Name, s.SubmissionKey = name, key
	var j Job
	f.call(http.MethodPost, "/api/jobs", s, &j)
	f.ids[j.ID] = key
	f.record("submit", item4JobReason(&j))
	return j
}

func (f *item4EvidenceFixture) report(free float64, running ...*Job) Reply {
	f.t.Helper()
	m := f.machine
	m.HostAvailableMemoryGB, m.FreeHostMemoryGB = free, free
	req := Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol}
	for _, j := range running {
		req.Attempts = append(req.Attempts, AttemptReport{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session, Started: true})
	}
	var reply Reply
	f.call(http.MethodPost, "/api/workers/checkin", req, &reply)
	f.record("check-in", struct {
		Machine string
		Session string
		FreeGB  float64
		Offers  []item4Offer
	}{m.ID, m.Session, free, item4Offers(reply)})
	return reply
}

type item4Offer struct {
	Execution
	Session, Machine string
	Devices          []string
	Memory           *MemoryPools
	Envelope         *JobMemoryEnvelope
	Stop, Kill, Save bool
	Cancel           bool
	Grace            float64
	Cause            MoveReason
	PriorityStop     *PriorityPreemption
}

func item4Offers(reply Reply) []item4Offer {
	var offers []item4Offer
	for _, d := range reply.Attempts {
		offer := item4Offer{Execution: d.Execution, Session: d.Session, Stop: d.Stop, Kill: d.Kill,
			Save: d.SaveAndExit, Cancel: d.UserCancel, Grace: d.GraceSeconds, Cause: d.MoveReason, PriorityStop: d.PriorityStop}
		if j := d.Job; j != nil {
			offer.Machine, offer.Devices, offer.Memory, offer.Envelope = j.Machine, j.AllocatedDevices, j.Memory, j.MemoryEnvelope
		}
		offers = append(offers, offer)
	}
	return offers
}

func (f *item4EvidenceFixture) start(id string, ram float64) *Job {
	f.t.Helper()
	check := f.report(64)
	for _, d := range check.Attempts {
		if j := d.Job; j != nil && j.ID == id {
			if ram > 0 && (j.Memory == nil || j.Memory.RAM.ChargeGB != ram) {
				f.t.Fatalf("offer charge = %+v, want %g GiB", j.Memory, ram)
			}
			f.call(http.MethodPost, "/api/workers/launch", HostLaunch{
				Kind: "batch", Key: j.ID, Attempt: strconv.Itoa(j.Attempt), Machine: j.Machine, Session: j.Session,
			}, nil)
			f.call(http.MethodPost, "/api/workers/started", result(j, false), nil)
			return j
		}
	}
	f.t.Fatalf("missing offer for %s: %+v", id, check.Attempts)
	return nil
}

func (f *item4EvidenceFixture) complete(j *Job, peak float64, limited bool) {
	f.t.Helper()
	receipt := result(j, true)
	receipt.MemoryPeak = &AttemptMemoryPeak{HostGB: &peak}
	if limited {
		receipt.MemoryPeak.Events = &MemoryEventCounts{Max: 1}
	}
	f.call(http.MethodPost, "/api/workers/complete", receipt, nil)
	var completed Job
	f.call(http.MethodGet, "/api/jobs/"+j.ID, nil, &completed)
	if completed.State != "succeeded" || !completed.ReleaseConfirmed {
		f.t.Fatalf("run did not complete with release: state=%s release=%t", completed.State, completed.ReleaseConfirmed)
	}
	f.record("complete", item4JobReason(&completed))
}

type item4Reason struct {
	ID     string `json:"id"`
	State  string `json:"state"`
	Reason string `json:"reason"`
	Code   string `json:"diagnostic_code"`
	Next   string `json:"next"`
	Hold   *Hold  `json:"hold"`
}

func item4JobReason(j *Job) item4Reason {
	return item4Reason{ID: j.ID, State: j.State, Reason: j.Reason, Code: j.DiagnosticCode, Hold: j.Hold}
}

func (f *item4EvidenceFixture) readReasons(id string) (got struct {
	Compact, Detail, Wait, History item4Reason
	Paused                         []CompactPaused
}) {
	f.t.Helper()
	var compact struct {
		Jobs   []item4Reason
		Paused []CompactPaused
	}
	var history struct{ Jobs []item4Reason }
	var wait struct{ Jobs []item4Reason }
	f.call(http.MethodGet, "/api/status?jobs=active", nil, &compact)
	f.call(http.MethodGet, "/api/jobs/"+id, nil, &got.Detail)
	f.call(http.MethodPost, "/api/wait", WaitRequest{IDs: []string{id}}, &wait)
	f.call(http.MethodGet, "/api/status?detail=full&sections=jobs", nil, &history)
	find := func(jobs []item4Reason) item4Reason {
		for _, j := range jobs {
			if j.ID == id {
				return j
			}
		}
		return item4Reason{}
	}
	got.Compact, got.Wait, got.History = find(compact.Jobs), find(wait.Jobs), find(history.Jobs)
	for _, group := range compact.Paused {
		if slices.Contains(group.IDs, id) {
			got.Paused = append(got.Paused, group)
		}
	}
	f.record("reasons", got)
	return got
}
