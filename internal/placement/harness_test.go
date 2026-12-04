package placement_test

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"mycelium/internal/placement"
	"mycelium/internal/scenario"
)

// harness is a stand-in queue over the consumer and worker HTTP seam. It
// stores only facts (specs, states, attempts, reports, measurements and
// files) and asks placement.Place for every start, stop, preparation and
// waiting reason. It exists to drive the scenarios against the new planner
// before the planner is wired into the queue.
type harness struct {
	mu    sync.Mutex
	path  string
	clock *scenario.Clock
	// suspect, when set, is the queue's own worker freshness classification
	// (workerSuspect), the adapter fact the planner reads as Silent. The
	// differential test supplies the current queue's; without it the fixture
	// classifies from each worker's advertised check-in period.
	suspect func() map[string]bool
	// check, when set, sees every plan with the snapshot it was made from.
	check func(placement.Snapshot, placement.Plan)
	facts
}

type facts struct {
	Seq       int
	Rev       uint64               // The queue revision: every placement fact change moves it.
	LastStop  map[string]time.Time // When each machine last had a memory stop.
	Jobs      map[string]*job
	Machines  map[string]*machine
	History   map[string][]placement.Run
	Family    map[string][]placement.Run
	First     map[string][]float64 // First clean RAM peak of each work, by sizing platform.
	Blobs     map[string][]byte
	Uploads   map[string]upload
	Policy    json.RawMessage
	PolicyRev uint64
	Disabled  map[string]string // host/identity -> reason
	DeviceRev uint64
	HostOff   map[string]bool
	Service   []placement.Service
	// Extensions are the registered extensions by the job kind they run.
	Extensions map[string]extension
}

// extension is what placement reads from a registered extension: its card
// setup runs on the worker before its first job there.
type extension struct {
	Name      string   `yaml:"name"`
	Platforms []string `yaml:"platforms"`
	Kinds     []string `yaml:"kinds"`
	CardGB    float64  `yaml:"memory_gb"`
	HostGB    float64  `yaml:"host_memory_gb"`
}

type job struct {
	ID       string
	Spec     scenario.Spec
	State    string
	Queued   time.Time
	Waiting  time.Time // When it last started waiting.
	Paused   bool
	PauseRev uint64
	Rev      uint64
	Outputs  scenario.FileManifest
	Attempts []attempt
	Avoid    map[string][]avoidance
	Guard    time.Duration    // Rank-reclaim protection, stored when rank reclaim moves it.
	Yield    *placement.Yield // A MY-26 move keeps it off the machine it left.
	Resume   bool             // Mycelium stopped it for its own maintenance.
	Stopped  int              // Production preemptions.
}

type avoidance struct {
	Cause string    `json:"cause"`
	Until time.Time `json:"until"`
}

type attempt struct {
	placement.Attempt
	Session  string
	StopAt   time.Time
	Save     bool
	Evidence json.RawMessage // A memory stop's evidence, in the queue's wire form.
	Launched bool
	Released bool // The worker released its resources; the result is still to come.
}

type machine struct {
	Report    scenario.Machine
	Seen      time.Time     // Its last check-in.
	Period    time.Duration // The check-in period it advertises.
	Age       time.Duration
	Preparing []placement.Preparation
	Attempts  []scenario.AttemptReport
}

type upload struct {
	SHA    string
	Length int64
}

func openHarness(root string, clock *scenario.Clock) (scenario.Backend, error) {
	return openHarnessWith(root, clock, nil)
}

func openHarnessWith(root string, clock *scenario.Clock, suspect func() map[string]bool) (scenario.Backend, error) {
	h, err := newHarness(filepath.Join(root, "facts.json"), clock)
	if err != nil {
		return scenario.Backend{}, err
	}
	h.suspect = suspect
	return h.backend(), nil
}

// newHarness opens the facts at path; an empty path keeps them in memory.
func newHarness(path string, clock *scenario.Clock) (*harness, error) {
	h := &harness{path: path, clock: clock}
	h.facts = facts{Jobs: map[string]*job{}, Machines: map[string]*machine{}, History: map[string][]placement.Run{},
		Family: map[string][]placement.Run{}, First: map[string][]float64{}, Extensions: map[string]extension{},
		Blobs: map[string][]byte{}, Uploads: map[string]upload{}, Disabled: map[string]string{}, HostOff: map[string]bool{}, LastStop: map[string]time.Time{}}
	if path == "" {
		return h, nil
	}
	if data, err := os.ReadFile(h.path); err == nil {
		if err := json.Unmarshal(data, &h.facts); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return h, nil
}

func (h *harness) backend() scenario.Backend {
	mux := http.NewServeMux()
	route := func(pattern string, f func(*http.Request) (any, error)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			h.mu.Lock()
			if r.Method != http.MethodGet && r.Method != http.MethodHead {
				h.Rev++
			}
			out, err := f(r)
			if err == nil {
				err = h.save()
			}
			h.mu.Unlock()
			var status httpStatus
			switch {
			case errors.As(err, &status):
				w.WriteHeader(int(status))
				return
			case err != nil:
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"code": "request_invalid", "error": err.Error()})
				return
			}
			if raw, ok := out.(rawReply); ok {
				for k, v := range raw.headers {
					w.Header().Set(k, v)
				}
				w.WriteHeader(raw.status)
				_, _ = w.Write(raw.body)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(out)
		})
	}
	route("POST /api/jobs", h.submit)
	route("GET /api/jobs/{id}", func(r *http.Request) (any, error) { return h.status(r.PathValue("id")) })
	route("POST /api/jobs/{id}/{action}", h.control)
	route("POST /api/wait", h.wait)
	route("POST /api/workers/checkin", h.checkin)
	route("POST /api/workers/launch", h.launch)
	route("POST /api/workers/started", h.started)
	route("POST /api/workers/complete", h.complete)
	route("GET /api/policy", func(*http.Request) (any, error) {
		return map[string]any{"revision": h.PolicyRev, "policy": h.Policy}, nil
	})
	route("PUT /api/policy", h.putPolicy)
	route("POST /api/hosts/{host}/devices/maintenance", h.maintenance)
	route("POST /api/hosts/{host}/maintenance", h.hostMaintenance)
	route("HEAD /api/files/blobs/{sha}", h.blob)
	route("GET /api/files/blobs/{sha}", h.blob)
	route("POST /api/files/uploads/", h.createUpload)
	route("PATCH /api/files/uploads/{id}", h.patchUpload)
	route("POST /api/extensions", h.registerExtension)
	tick := func() error {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.Rev++
		h.apply(h.plan(), "")
		return h.save()
	}
	return scenario.Backend{Handler: mux, Tick: tick, Close: func() error { return nil }}
}

// plan asks the planner, and shows the plan to the checker.
func (h *harness) plan() placement.Plan {
	s := h.snapshot()
	p := placement.Place(s, h.clock)
	if h.check != nil {
		h.check(s, p)
	}
	return p
}

func (h *harness) registerExtension(r *http.Request) (any, error) {
	var in struct {
		Files map[string][]byte `json:"files"`
	}
	if err := decode(r, &in); err != nil {
		return nil, err
	}
	var e extension
	if err := yaml.Unmarshal(in.Files["extension.yaml"], &e); err != nil {
		return nil, err
	}
	for _, kind := range e.Kinds {
		h.Extensions[kind] = e
	}
	return map[string]any{}, nil
}

type httpStatus int

func (s httpStatus) Error() string { return http.StatusText(int(s)) }

type rawReply struct {
	status  int
	headers map[string]string
	body    []byte
}

func (h *harness) save() error {
	if h.path == "" {
		return nil
	}
	data, err := json.Marshal(h.facts)
	if err != nil {
		return err
	}
	return os.WriteFile(h.path, data, 0o600)
}

func decode(r *http.Request, v any) error { return json.NewDecoder(r.Body).Decode(v) }

func (h *harness) submit(r *http.Request) (any, error) {
	var s scenario.Spec
	if err := decode(r, &s); err != nil {
		return nil, err
	}
	// Submit validation belongs to the queue core, not the planner. These are
	// just the refusals the placement scenarios exercise.
	if s.Needs.HostMemoryGB < 0 || s.SizeHint != nil {
		return nil, httpStatus(http.StatusBadRequest)
	}
	if p := s.Advanced; p != nil && p.Pin != nil {
		category, detail, ok := strings.Cut(p.Pin.Reason, ":")
		if !ok || strings.TrimSpace(detail) == "" || category != "architecture" && category != "data_residency" {
			return nil, httpStatus(http.StatusBadRequest)
		}
	}
	h.Seq++
	j := &job{ID: fmt.Sprintf("%032x", h.Seq), Spec: s, State: "queued", Queued: h.clock.Now(), Waiting: h.clock.Now(), Rev: 1}
	h.Jobs[j.ID] = j
	h.apply(h.plan(), "")
	return h.view(j), nil
}

func (h *harness) view(j *job) scenario.Job {
	out := scenario.Job{ID: j.ID, State: j.State, PauseRevision: j.PauseRev, OutputRefs: j.Outputs}
	if len(j.Avoid) > 0 {
		data, _ := json.Marshal(j.Avoid)
		_ = json.Unmarshal(data, &out.HostAvoidance)
	}
	if n := len(j.Attempts); n > 0 {
		a := j.Attempts[n-1]
		out.Attempt, out.Session = a.Number, a.Session
		if a.Live {
			out.Machine, out.AllocatedDevices = a.Machine, a.Devices
			prior := 0.0
			for _, earlier := range j.Attempts[:n-1] {
				if earlier.Platform == a.Platform {
					prior = max(prior, earlier.HighWaterRAM)
				}
			}
			memory := map[string]any{"ram": map[string]any{"charge_gb": a.RAM, "prior_peak_gb": prior}}
			if len(a.Devices) > 0 && !strings.HasSuffix(a.Platform, "/unified") {
				memory["card"] = map[string]any{"charge_gb": a.Card}
			}
			if a.Measured {
				memory["measured_ram"] = true
			}
			out.Memory, _ = json.Marshal(memory)
		}
		if j.State == "succeeded" {
			out.Machine = a.Machine
		}
		if a.Live && a.Stopping && a.StopCause == "memory" {
			out.Reason = "memory_pressure"
		}
		if a.Released {
			out.ReleaseConfirmed, out.Reason = true, "released; awaiting final result"
			out.Copies = append(out.Copies, struct {
				Attempt          int    `json:"attempt"`
				Machine          string `json:"machine"`
				ReleaseConfirmed bool   `json:"release_confirmed"`
			}{a.Number, a.Machine, true})
		}
	}
	return out
}

func (h *harness) status(id string) (any, error) {
	j := h.Jobs[id]
	if j == nil {
		return nil, httpStatus(http.StatusNotFound)
	}
	out := h.view(j)
	if j.State == "queued" || j.State == "paused" {
		// Status is computed when asked, from the same plan.
		reason := placement.Place(h.snapshot(), h.clock).Waiting[id]
		out.Reason = reason.String()
		out.Hold = &struct {
			Kind   string `json:"kind"`
			Owner  string `json:"owner"`
			Next   string `json:"next"`
			Detail string `json:"detail"`
		}{Kind: map[placement.Wait]string{
			placement.StartingSoon: "waiting_for_worker", placement.WaitingForRoom: "waiting_for_room", placement.Preparing: "unprepared",
			placement.WaitingUpstream: "upstream", placement.PausedByYou: "paused", placement.NeedsYou: "needs_you",
			placement.NeedsOwner: "needs_owner", placement.CannotRun: "no_eligible_host",
		}[reason.Kind], Owner: reason.Owner(), Next: reason.Next(), Detail: reason.Detail}
		if out.Hold.Owner == "mycelium" {
			out.Hold.Owner = "queue"
		}
		out.DiagnosticCode = reason.Code
	}
	return out, nil
}

func (h *harness) control(r *http.Request) (any, error) {
	j := h.Jobs[r.PathValue("id")]
	if j == nil {
		return nil, httpStatus(http.StatusNotFound)
	}
	switch r.PathValue("action") {
	case "pause":
		if j.State != "queued" {
			return nil, httpStatus(http.StatusConflict)
		}
		j.Paused, j.State = true, "paused"
		j.PauseRev++
	case "resume":
		var in scenario.ResumeJobRequest
		if err := decode(r, &in); err != nil {
			return nil, err
		}
		if !j.Paused || in.IfRevision != j.PauseRev {
			return nil, httpStatus(http.StatusConflict)
		}
		j.Paused, j.State = false, "queued"
		j.PauseRev++
	default:
		return nil, httpStatus(http.StatusNotFound)
	}
	j.Rev++
	return h.view(j), nil
}

func (h *harness) wait(r *http.Request) (any, error) {
	var in scenario.WaitRequest
	if err := decode(r, &in); err != nil {
		return nil, err
	}
	var out scenario.WaitReply
	for _, id := range in.IDs {
		if j := h.Jobs[id]; j != nil {
			out.Jobs = append(out.Jobs, scenario.WaitState{ID: id, State: j.State, Revision: j.Rev})
		}
	}
	return out, nil
}

func (h *harness) putPolicy(r *http.Request) (any, error) {
	var in struct {
		Expected uint64          `json:"expected_revision"`
		Policy   json.RawMessage `json:"policy"`
	}
	if err := decode(r, &in); err != nil {
		return nil, err
	}
	if in.Expected != h.PolicyRev {
		return nil, httpStatus(http.StatusConflict)
	}
	h.Policy = in.Policy
	h.PolicyRev++
	return nil, nil
}

func (h *harness) maintenance(r *http.Request) (any, error) {
	var in struct {
		Action, Platform, Identity, Reason string
		IfRevision                         *uint64 `json:"if_revision"`
	}
	if err := decode(r, &in); err != nil {
		return nil, err
	}
	if in.IfRevision == nil || *in.IfRevision != h.DeviceRev {
		return nil, httpStatus(http.StatusConflict)
	}
	key := r.PathValue("host") + "/" + in.Identity
	switch in.Action {
	case "disable":
		h.Disabled[key] = "disabled: " + in.Reason
	case "enable":
		delete(h.Disabled, key)
	default:
		return nil, httpStatus(http.StatusBadRequest)
	}
	h.DeviceRev++
	return nil, nil
}

func (h *harness) hostMaintenance(r *http.Request) (any, error) {
	var in struct {
		Action string
		Stop   bool
	}
	if err := decode(r, &in); err != nil {
		return nil, err
	}
	host := r.PathValue("host")
	h.HostOff[host] = in.Action == "disable"
	if in.Action == "disable" && in.Stop {
		// Mycelium's own maintenance stops what runs there; the work resumes
		// afterwards in its rank's turn.
		for _, j := range h.Jobs {
			n := len(j.Attempts)
			if n == 0 || !j.Attempts[n-1].Live || j.Attempts[n-1].Stopping {
				continue
			}
			if m := h.Machines[j.Attempts[n-1].Machine]; m != nil && m.Report.HostID == host {
				a := &j.Attempts[n-1]
				a.Stopping, a.StopCause, a.StopAt, a.Save = true, "maintenance", h.clock.Now().Add(10*time.Second), j.Spec.Advanced != nil && j.Spec.Advanced.Resumable
				j.State, j.Resume = "stopping", true
				j.Rev++
			}
		}
	}
	return nil, nil
}

func (h *harness) blob(r *http.Request) (any, error) {
	data, ok := h.Blobs[r.PathValue("sha")]
	if !ok {
		return nil, httpStatus(http.StatusNotFound)
	}
	if r.Method == http.MethodHead {
		return rawReply{status: http.StatusOK}, nil
	}
	return rawReply{status: http.StatusOK, body: data}, nil
}

func (h *harness) createUpload(r *http.Request) (any, error) {
	length, err := strconv.ParseInt(r.Header.Get("Upload-Length"), 10, 64)
	if err != nil {
		return nil, err
	}
	var sha string
	for _, pair := range strings.Split(r.Header.Get("Upload-Metadata"), ",") {
		if k, v, ok := strings.Cut(pair, " "); ok && k == "sha256" {
			sha = string(mustBase64(v))
		}
	}
	h.Seq++
	id := strconv.Itoa(h.Seq)
	h.Uploads[id] = upload{SHA: sha, Length: length}
	if length == 0 {
		h.Blobs[sha] = nil
	}
	return rawReply{status: http.StatusCreated, headers: map[string]string{"Location": "/api/files/uploads/" + id}}, nil
}

func (h *harness) patchUpload(r *http.Request) (any, error) {
	u, ok := h.Uploads[r.PathValue("id")]
	if !ok {
		return nil, httpStatus(http.StatusNotFound)
	}
	data, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != u.SHA || int64(len(data)) != u.Length {
		return nil, httpStatus(http.StatusBadRequest)
	}
	h.Blobs[u.SHA] = data
	delete(h.Uploads, r.PathValue("id"))
	return rawReply{status: http.StatusNoContent}, nil
}

// live finds the job's live attempt for a worker's execution report.
func (h *harness) live(e scenario.Execution) (*job, *attempt) {
	j := h.Jobs[e.ID]
	if j == nil || len(j.Attempts) == 0 {
		return nil, nil
	}
	a := &j.Attempts[len(j.Attempts)-1]
	if a.Number != e.Attempt || !a.Live && !a.Released {
		return nil, nil
	}
	return j, a
}

func (h *harness) launch(r *http.Request) (any, error) {
	var in scenario.HostLaunch
	if err := decode(r, &in); err != nil {
		return nil, err
	}
	n, _ := strconv.Atoi(in.Attempt)
	if _, a := h.live(scenario.Execution{ID: in.Key, Attempt: n}); a == nil || a.Released {
		return nil, httpStatus(http.StatusConflict)
	}
	return nil, nil
}

func (h *harness) started(r *http.Request) (any, error) {
	var in scenario.Result
	if err := decode(r, &in); err != nil {
		return nil, err
	}
	j, a := h.live(in.Execution)
	if a == nil || a.Released {
		return nil, httpStatus(http.StatusConflict)
	}
	a.Started, a.Launched, j.State = h.clock.Now(), true, "running"
	j.Rev++
	return nil, nil
}

func (h *harness) complete(r *http.Request) (any, error) {
	var in scenario.Result
	if err := decode(r, &in); err != nil {
		return nil, err
	}
	j, a := h.live(in.Execution)
	if a == nil {
		return nil, httpStatus(http.StatusConflict)
	}
	now := h.clock.Now()
	a.Live = false
	ran := a.Started
	if ran.IsZero() {
		ran = a.Offered
	}
	if in.Success || in.ReleaseOnly || a.Stopping {
		// Recent service by tier and resource family is the fair-share fact.
		pj := h.job(j)
		h.Service = append(h.Service, placement.Service{Tier: h.policy().Tier(pj.Project, pj.Class), Family: pj.Family(), Project: pj.Project,
			Seconds: now.Sub(ran).Seconds(), At: now})
	}
	switch {
	case in.ReleaseOnly:
		a.Released = true
	case in.Success:
		j.State, j.Outputs, a.Released = "succeeded", in.OutputRefs, false
		if p := in.MemoryPeak; p != nil && (p.Learned != nil && p.Learned.RAM.Complete || p.Learned == nil && p.HostGB > 0) {
			run := placement.Run{Platform: a.Platform, RAM: p.HostGB, Took: now.Sub(ran)}
			switch {
			case p.Learned != nil:
				run.RAM = p.Learned.RAM.PeakGB
				if p.Learned.Card.Complete {
					run.Card = p.Learned.Card.PeakGB
				}
			case len(a.Devices) == 1:
				// A previous-release worker's card peak; a group's total
				// can't size one card.
				run.Card = p.DeviceGB
			}
			// The run sizes the same work, its family, and, as the work's first
			// clean run on this sizing platform, R6's platform median.
			key, platform := workKey(j.Spec), sizingPlatform(a.Platform)
			if !slices.ContainsFunc(h.History[key], func(r placement.Run) bool { return sizingPlatform(r.Platform) == platform }) {
				h.First[platform] = append(h.First[platform], run.RAM)
			}
			h.History[key] = append(h.History[key], run)
			h.Family[familyKey(j.Spec)] = append(h.Family[familyKey(j.Spec)], run)
		}
	case a.Stopping:
		// A confirmed release requeues the work without charging it.
		j.State, a.Ended, j.Waiting = "queued", a.StopCause, now
	case in.ExecutionCause != nil && in.ExecutionCause.Class == "command_exit":
		// A failed command retries elsewhere first, avoiding this machine
		// for as long as the attempt ran (the queue's existing rule).
		if j.Avoid == nil {
			j.Avoid = map[string][]avoidance{}
		}
		j.Avoid[a.Machine] = append(j.Avoid[a.Machine], avoidance{Cause: "command_exit", Until: now.Add(max(time.Second, now.Sub(ran)))})
		j.State, j.Waiting = "queued", now
	default:
		j.State = "failed"
	}
	a.Stopping = false
	j.Rev++
	return nil, nil
}

// workKey names the same work: project, name, command and declared needs.
// memoryEvidence is a memory stop as the queue's directive names it.
func memoryEvidence(s placement.Stop, m *machine) json.RawMessage {
	e := map[string]any{"cause": "memory_pressure", "victim": s.Job,
		"memory_sample": map[string]float64{"expected_gb": s.Expected, "peak_gb": s.Peak}}
	if card, ok := strings.CutPrefix(s.Pool, "card/"); ok {
		e["demand"] = "device/" + card
		e["device_pool"] = map[string]any{"free_gb": s.Free + s.Keep, "overage_gb": s.Overshoot, "trigger": s.Trigger}
	} else {
		e["demand"] = "host/" + m.Report.HostID
		e["memory_pool"] = map[string]any{"available_gb": s.Free + s.Keep, "reserve_gb": s.Keep, "grace_seconds": s.Grace.Seconds(), "trigger": s.Trigger}
	}
	data, _ := json.Marshal(e)
	return data
}

// familyKey is the work family: project and name (the queue's memoryFamily).
func familyKey(s scenario.Spec) string { return s.Project + "\x00" + s.Name }

// sizingPlatform is OS, backend and layout: what a learned size applies to.
func sizingPlatform(platform string) string {
	if p := strings.Split(platform, "/"); len(p) == 4 {
		return p[0] + "/" + p[2] + "/" + p[3]
	}
	return platform
}

func workKey(s scenario.Spec) string {
	needs, _ := json.Marshal(s.Needs)
	return strings.Join(append([]string{s.Project, s.Name, string(needs)}, s.Run.Command...), "\x00")
}

func (h *harness) checkin(r *http.Request) (any, error) {
	var c scenario.Checkin
	if err := decode(r, &c); err != nil {
		return nil, err
	}
	h.report(c, r.Header.Get("X-Myce-Checkin-Period"), r.Header.Get("X-Myce-Memory-Stop-Sample-Age"))
	now, id := h.clock.Now(), c.Machine.ID
	m := h.Machines[id]
	var reply scenario.Reply
	// Re-deliver an assignment whose offer the worker never acted on.
	for _, j := range h.Jobs {
		n := len(j.Attempts)
		if n == 0 {
			continue
		}
		a := j.Attempts[n-1]
		if a.Live && !a.Launched && !a.Stopping && a.Machine == id && a.Session == c.Machine.Session &&
			!slices.ContainsFunc(c.Attempts, func(r scenario.AttemptReport) bool { return r.ID == j.ID }) {
			out := h.view(j)
			reply.Attempts = append(reply.Attempts, scenario.AttemptDirective{Execution: scenario.Execution{ID: j.ID, Attempt: a.Number}, Job: &out})
		}
	}
	reply.Attempts = append(reply.Attempts, h.apply(h.plan(), id)...)
	// Re-deliver every preparation until the worker reports it prepared.
	for _, p := range m.Preparing {
		reply.EnvironmentPlan = append(reply.EnvironmentPlan, struct {
			Key    string              `json:"key"`
			Launch scenario.HostLaunch `json:"launch"`
		}{p.Environment, scenario.HostLaunch{Kind: "environment", Key: p.Environment, Attempt: "1", Machine: id, Session: c.Machine.Session, Demand: p.Job}})
	}
	for _, j := range h.Jobs {
		n := len(j.Attempts)
		if n == 0 || !j.Attempts[n-1].Live || !j.Attempts[n-1].Stopping || j.Attempts[n-1].Machine != id {
			continue
		}
		a := j.Attempts[n-1]
		stop, _ := json.Marshal(map[string]string{"cause": a.StopCause, "demand": a.StopFor, "victim": j.ID})
		raw, why := json.RawMessage(stop), ""
		if a.Evidence != nil {
			raw, why = a.Evidence, "memory_pool_pressure"
		}
		reply.Attempts = append(reply.Attempts, scenario.AttemptDirective{Execution: scenario.Execution{ID: j.ID, Attempt: a.Number},
			Stop: true, Kill: !now.Before(a.StopAt), GraceSeconds: max(0, a.StopAt.Sub(now).Seconds()), SaveAndExit: a.Save, PriorityStop: &raw, MoveReason: why})
	}
	return reply, nil
}

// report records a check-in's facts: the worker's report, its attempts'
// high-waters, and what a fresh worker process lost.
func (h *harness) report(c scenario.Checkin, period, age string) {
	now, id := h.clock.Now(), c.Machine.ID
	m := h.Machines[id]
	if m == nil {
		m = &machine{}
		h.Machines[id] = m
	}
	if c.Fresh {
		// A fresh worker process lost every attempt of its previous session.
		for _, j := range h.Jobs {
			if n := len(j.Attempts); n > 0 && j.Attempts[n-1].Live && j.Attempts[n-1].Machine == id && j.Attempts[n-1].Session != c.Machine.Session {
				j.Attempts[n-1].Live, j.Attempts[n-1].Ended, j.State, j.Waiting = false, "lost", "queued", now
				j.Rev++
			}
		}
	}
	m.Report, m.Age, m.Attempts, m.Seen = c.Machine, 0, c.Attempts, now
	m.Period, _ = time.ParseDuration(period)
	if c.Machine.MemoryShadow != nil {
		m.Age = c.Machine.MemoryShadow.Age
		if age != "" {
			m.Age, _ = time.ParseDuration(age)
		}
	}
	m.Preparing = slices.DeleteFunc(m.Preparing, func(p placement.Preparation) bool {
		return slices.Contains(c.Machine.Environments, p.Environment)
	})
	snapshot := h.snapshot()
	// Attempt high-waters are facts: keep the largest each pool has shown.
	for i := range snapshot.Machines {
		pm := &snapshot.Machines[i]
		if pm.ID != id {
			continue
		}
		for _, j := range h.Jobs {
			n := len(j.Attempts)
			if n == 0 || !j.Attempts[n-1].Live || j.Attempts[n-1].Machine != id {
				continue
			}
			a := &j.Attempts[n-1]
			key := placement.AttemptKey{Job: j.ID, Attempt: a.Number}
			if u := pm.RAM.Usage[key]; u.Sampled {
				a.HighWaterRAM = max(a.HighWaterRAM, u.HighWater, u.Footprint)
			}
			for _, card := range pm.Cards {
				if u := card.Usage[key]; u.Sampled && slices.Contains(a.Devices, card.ID) {
					a.HighWaterCard = max(a.HighWaterCard, u.HighWater, u.Footprint)
				}
			}
		}
	}
}

// session is the worker session that holds a machine now.
func (h *harness) session(id string) string {
	if m := h.Machines[id]; m != nil {
		return m.Report.Session
	}
	return ""
}

// apply carries out a plan as the queue adapter does: each action only while
// its fence holds, against the revision and worker sessions now, and then
// the revision moves on. Stops apply on any machine; starts and
// preparations only for the worker checking in, whose new offers it returns.
func (h *harness) apply(plan placement.Plan, worker string) []scenario.AttemptDirective {
	rev, now := h.Rev, h.clock.Now()
	defer func() { h.Rev++ }()
	for _, s := range plan.Stops {
		j := h.Jobs[s.Job]
		if j == nil || len(j.Attempts) == 0 {
			continue
		}
		a := &j.Attempts[len(j.Attempts)-1]
		if !a.Live || !s.Fence.Holds(rev, a.Session, a.Number) {
			continue
		}
		a.Stopping, a.StopCause, a.StopFor, a.StopAt, a.Save = true, s.Cause, s.For, now.Add(s.Grace), s.Save
		switch s.Cause {
		case "memory":
			a.Evidence = memoryEvidence(s, h.Machines[s.Machine])
			h.LastStop[s.Machine] = now
		case "priority":
			j.Stopped++
		case "rank":
			j.Guard = s.Guard // Rank moves never count as production preemptions.
		case "move":
			j.Yield = &placement.Yield{Demand: s.For, Machine: s.Machine}
		}
		j.State = "stopping"
		j.Rev++
	}
	var offers []scenario.AttemptDirective
	if worker == "" {
		return offers
	}
	session := h.session(worker)
	for _, s := range plan.Starts {
		j := h.Jobs[s.Job]
		if s.Machine != worker || j == nil || !s.Fence.Holds(rev, session, 0) {
			continue
		}
		a := attempt{Session: session, Attempt: placement.Attempt{Number: len(j.Attempts) + 1, Machine: worker, Platform: s.Platform,
			Session: session, Devices: s.Devices, Cores: s.Cores, RAM: s.RAM, Card: s.Card, Measured: s.Measured, Offered: now, Live: true}}
		j.Resume = false
		j.Attempts = append(j.Attempts, a)
		j.State = "running"
		j.Rev++
		out := h.view(j)
		offers = append(offers, scenario.AttemptDirective{Execution: scenario.Execution{ID: j.ID, Attempt: a.Number}, Job: &out})
	}
	m := h.Machines[worker]
	for _, p := range plan.Prepares {
		if p.Machine == worker && m != nil && p.Fence.Holds(rev, session, 0) {
			m.Preparing = append(m.Preparing, placement.Preparation{Environment: p.Environment, Job: p.Job, Cores: p.Cores, Device: p.Device})
		}
	}
	return offers
}

func (h *harness) policy() placement.Policy {
	var policy struct {
		Tiers []struct {
			Name      string   `json:"name"`
			Selectors []string `json:"selectors"`
		} `json:"tiers"`
		Projects map[string]struct {
			Weight        float64 `json:"weight"`
			MaxConcurrent int     `json:"max_concurrent"`
		} `json:"projects"`
	}
	_ = json.Unmarshal(h.Policy, &policy)
	var out placement.Policy
	for _, t := range policy.Tiers {
		out.Tiers = append(out.Tiers, placement.Tier{Name: t.Name, Selectors: t.Selectors})
	}
	out.Projects = map[string]placement.Project{}
	for name, p := range policy.Projects {
		out.Projects[name] = placement.Project{Weight: p.Weight, MaxConcurrent: p.MaxConcurrent}
	}
	return out
}

// snapshot turns the stored facts into the planner's input at the current
// revision.
func (h *harness) snapshot() placement.Snapshot {
	s := placement.Snapshot{Policy: h.policy(), Service: h.Service, Revision: h.Rev, FirstRuns: h.First}
	ids := make([]string, 0, len(h.Machines))
	for id := range h.Machines {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		s.Machines = append(s.Machines, h.machine(h.Machines[id]))
	}
	jobs := make([]string, 0, len(h.Jobs))
	for id := range h.Jobs {
		jobs = append(jobs, id)
	}
	slices.Sort(jobs)
	for _, id := range jobs {
		j := h.Jobs[id]
		if j.State == "succeeded" || j.State == "failed" {
			continue
		}
		s.Jobs = append(s.Jobs, h.job(j))
	}
	return s
}

const gib = 1 << 30

// silent is the adapter's freshness fact. A worker that reported at this
// instant is fresh. Otherwise the queue's classification decides; the
// fixture's stand-in for it is one expected check-in at the advertised
// period plus one missed-arrival confirmation.
func (h *harness) silent(m *machine) bool {
	now := h.clock.Now()
	switch {
	case !m.Seen.Before(now):
		return false
	case h.suspect != nil:
		return h.suspect()[m.Report.ID]
	}
	return now.Sub(m.Seen) >= 2*max(m.Period, time.Second)
}

func (h *harness) machine(m *machine) placement.Machine {
	rep := m.Report
	pm := placement.Machine{ID: rep.ID, Session: rep.Session, Slots: rep.MaxJobs, Builder: rep.EnvironmentBuilder, Environments: rep.Environments,
		Preparing: m.Preparing, Disabled: h.HostOff[rep.HostID], Cached: rep.CachedSharedInputs, LastMemoryStop: h.LastStop[rep.ID],
		Silent:         h.silent(m),
		MeasuredGroups: slices.Contains(rep.Capabilities, "measured_xpu_group_v1")}
	if p := rep.CapabilityProfile; p != nil {
		pm.OS, pm.Arch, pm.Cores, pm.MemoryTotal = p.OS, p.Arch, p.LogicalCPUs, float64(p.SystemMemoryBytes)/gib
	}
	if o := rep.MemoryObservation; o != nil && o.TotalGB > 0 {
		pm.MemoryTotal = o.TotalGB
	}
	pm.MemoryTotal = max(pm.MemoryTotal, rep.FreeHostMemoryGB)
	// The measured routes (usesMeasuredRAM, hasMeasuredXPU).
	linux := pm.OS == "linux" && rep.MemoryContainment != nil && rep.MemoryContainment.State == "available" &&
		slices.Contains(rep.Capabilities, "measured_linux_ram_v1")
	keep := darwinKeep(rep)
	measuredCard := linux && slices.Contains(rep.Capabilities, "measured_xpu_card_v1")
	pm.RAM = placement.Pool{Free: rep.HostAvailableMemoryGB, Allowance: rep.HostMemoryBudgetGB, Capacity: rep.HostMemoryBudgetGB,
		Measured: keep > 0 || linux, Usage: map[placement.AttemptKey]placement.Usage{},
		Unknown: !rep.HostMemoryMeasured, Declared: rep.MemoryShadow == nil}
	if pm.RAM.Capacity == 0 && rep.CapabilityProfile != nil {
		pm.RAM.Capacity = float64(rep.CapabilityProfile.SystemMemoryBytes)/gib - keep
	}
	devices := rep.Devices
	if len(devices) == 0 && rep.GPU != "" && rep.GPU != "cpu" {
		devices = []scenario.Device{{ID: "0", Platform: rep.GPU, Unified: rep.UnifiedMemory, TotalMemoryGB: rep.TotalMemoryGB, FreeMemoryGB: rep.FreeMemoryGB}}
	}
	if !pm.RAM.Measured {
		// The host's own reading (hostReading): the available reading, within
		// the raw free memory less its margin when the worker sends one. A
		// unified CUDA host admits only from that physical reading.
		reading, o := rep.HostAvailableMemoryGB, rep.MemoryObservation
		unified := slices.ContainsFunc(devices, func(d scenario.Device) bool { return d.Platform == "cuda" && (d.Unified || d.MemoryMode == "unified") })
		if o != nil && o.TotalGB > 0 {
			reading = min(reading, o.TotalGB-o.UsedGB-max(keep, o.ReserveGB))
		} else if unified {
			pm.RAM.Unknown = true
		}
		pm.RAM.Reading = &reading
	}
	for _, a := range m.Attempts {
		if u := a.Memory; u != nil && u.FootprintGB != nil {
			pm.RAM.Usage[placement.AttemptKey{Job: a.ID, Attempt: a.Attempt}] = placement.Usage{Footprint: *u.FootprintGB, HighWater: *u.FootprintGB, Sampled: true}
		}
	}
	pools := map[string]scenario.MemoryPool{}
	if rep.MemoryShadow != nil {
		for _, p := range rep.MemoryShadow.Pools {
			pools[p.Name] = p
		}
	}
	// The worker's check-in period is one second; an older sample is stale.
	stale, sampled := m.Age > time.Second, h.clock.Now().Add(-m.Age)
	pool := func(dst *placement.Pool, p scenario.MemoryPool, keep float64) {
		dst.Stale, dst.SampledAt, dst.Keep, dst.Pressure = stale, sampled, max(keep, p.KeepGB), p.PressureWarning
		dst.Capacity = max(dst.Capacity, p.CapacityGB)
		dst.OwnersGrowth = max(0, p.OwnersForecast-p.OwnersGB)
		if p.FreeGB != nil {
			dst.Free, dst.Forecast = *p.FreeGB, p.ForecastFreeGB
		} else {
			dst.Free -= p.KeepGB
		}
		// The queue's own keep, when larger than the worker's, comes out of
		// the room the sample reports.
		dst.Free -= max(0, keep-p.KeepGB)
		// The pool sample names each attempt's use there; one without a
		// footprint isn't sampled yet.
		for _, a := range p.Attempts {
			u := placement.Usage{Expected: a.ExpectedGB}
			if a.FootprintGB != nil {
				u.Footprint, u.HighWater, u.Sampled = *a.FootprintGB, max(a.HighWaterGB, *a.FootprintGB), true
			}
			dst.Usage[placement.AttemptKey{Job: a.ID, Attempt: a.Attempt}] = u
		}
	}
	if p, ok := pools["ram"]; ok {
		pool(&pm.RAM, p, keep)
	} else if pm.RAM.Measured {
		pm.RAM.Unknown = true
	}
	for _, d := range devices {
		c := placement.Card{ID: d.ID, Backend: d.Platform, Unified: d.Unified || d.MemoryMode == "unified", OffReason: d.Reason}
		if reason, ok := h.Disabled[rep.HostID+"/"+d.Identity]; ok {
			c.OffReason = reason
		}
		c.Off = c.OffReason != ""
		reading := d.FreeMemoryGB - d.ReserveGB
		c.Pool = placement.Pool{Free: reading, Reading: &reading, Capacity: d.BudgetGB, Measured: measuredCard && d.Platform == "xpu" && !c.Unified,
			Usage: map[placement.AttemptKey]placement.Usage{}}
		if c.Capacity == 0 {
			c.Capacity = d.TotalMemoryGB
		}
		for _, a := range m.Attempts {
			if u := a.Memory; u != nil && u.DeviceGB != nil {
				c.Usage[placement.AttemptKey{Job: a.ID, Attempt: a.Attempt}] = placement.Usage{Footprint: *u.DeviceGB, HighWater: *u.DeviceGB, Sampled: true}
			}
		}
		if p, ok := pools["card/"+d.ID]; ok {
			pool(&c.Pool, p, 0)
		} else if c.Measured {
			c.Unknown = true // A measured card admits only from its sample.
		}
		pm.Cards = append(pm.Cards, c)
	}
	for _, v := range rep.DiskVolumes {
		pm.Disks = append(pm.Disks, placement.Disk{ID: v.ID, Free: float64(v.FreeBytes) / gib, Floor: float64(v.PayloadFloorBytes) / gib})
	}
	return pm
}

// darwinKeep is the queue's keep for a Mac with measured memory: its
// measured fastest growth over one sample period plus the measured 918 ms
// stop-to-free time (the queue's darwinStopKeep).
func darwinKeep(rep scenario.Machine) float64 {
	p := rep.CapabilityProfile
	if p == nil || p.OS != "darwin" || !slices.Contains(rep.Capabilities, "measured_darwin_memory_v1") || p.SystemMemoryBytes%gib != 0 {
		return 0
	}
	rate := map[uint64]float64{16: 5.40, 24: 4.10, 64: 11.61}[p.SystemMemoryBytes/gib]
	return rate * (0.2 + 0.918)
}

func (h *harness) job(j *job) placement.Job {
	s := j.Spec
	pj := placement.Job{ID: j.ID, Project: s.Project, Class: s.Class, QueuedAt: j.Queued, WaitingSince: j.Waiting, Paused: j.Paused,
		History: h.History[workKey(s)], FamilyRuns: h.Family[familyKey(s)], Guard: j.Guard, Yield: j.Yield, MaintenanceResume: j.Resume && j.State == "queued", PreemptionCount: j.Stopped}
	if pj.Class == "" {
		pj.Class = "experiment"
	}
	n := &pj.Needs
	switch {
	case len(s.Needs.Platform.Required) > 0:
		n.Backends = s.Needs.Platform.Required
	case s.Needs.Platform.Any:
		n.Backends = []string{"any"}
	}
	n.Cores, n.HostRAM, n.MinRAM, n.MinCard, n.CardHint = s.Needs.CPUCores, s.Needs.HostMemoryGB, s.Needs.MinHostMemoryGB, s.Needs.MinDeviceMemoryGB, s.Needs.MemoryGB
	n.Reasons = s.RequirementReasons
	if s.ExclusiveDevice {
		n.Exclusive = "device"
	}
	for _, in := range s.SharedInputs {
		pj.SharedInputs = append(pj.SharedInputs, cacheKey(in))
	}
	slices.Sort(pj.SharedInputs)
	for _, t := range s.Targets {
		n.Targets = append(n.Targets, placement.Target{OS: t.OS, Arch: t.Arch})
	}
	if a := s.Advanced; a != nil {
		pj.Resumable = a.Resumable
		if a.Exclusive != "" {
			n.Exclusive = a.Exclusive
		} else if a.ExclusiveDevice {
			n.Exclusive = "device"
		}
		if a.Pin != nil {
			n.Pin = placement.Pin{Machine: a.Pin.Host, Device: a.Pin.Device, Target: a.Pin.Target}
			// The queue lowers a pin's reason into the recorded reasons, under
			// the part it pins (lowerPin).
			n.Reasons = maps.Clone(n.Reasons)
			if n.Reasons == nil {
				n.Reasons = map[string]string{}
			}
			for key, part := range map[string]string{"host": a.Pin.Host, "device": a.Pin.Device, "target": a.Pin.Target} {
				if part != "" {
					n.Reasons[key] = a.Pin.Reason
				}
			}
		}
		if a.Disk != nil {
			n.Scratch = float64(a.Disk.MinScratchBytes) / gib
		}
	}
	if s.Environment != nil {
		data, _ := json.Marshal(s.Environment)
		sum := sha256.Sum256(data)
		pj.Environment = hex.EncodeToString(sum[:8])
	}
	if e, ok := h.Extensions[s.Kind]; ok {
		// An extension's card setup runs on the worker before its first job.
		pj.Environment, pj.SetupOnDevice = "extension/"+e.Name, true
		n.Backends, n.CardHint, n.HostRAM = e.Platforms, max(n.CardHint, e.CardGB), max(n.HostRAM, e.HostGB)
	}
	if s.After != nil {
		pj.Continuation = true
		if up := h.Jobs[s.After.Job]; up == nil || up.State != "succeeded" {
			pj.Upstream = s.After.Job
		}
	}
	for _, a := range j.Attempts {
		pa := a.Attempt
		pa.Session = a.Session
		pj.Attempts = append(pj.Attempts, pa)
	}
	// Stops made for it that have all released give it the next turn among
	// equal ranks.
	if j.State == "queued" {
		for _, other := range h.Jobs {
			if n := len(other.Attempts); n > 0 && other.Attempts[n-1].StopFor == j.ID {
				if a := other.Attempts[n-1]; a.Live {
					pj.Released = false
					break
				} else if a.Ended != "" {
					pj.Released = true
				}
			}
		}
	}
	for machine, spans := range j.Avoid {
		for _, s := range spans {
			if n.AvoidUntil == nil {
				n.AvoidUntil = map[string]time.Time{}
			}
			if s.Until.After(n.AvoidUntil[machine]) {
				n.AvoidUntil[machine] = s.Until
			}
		}
	}
	return pj
}

// cacheKey is the key a worker lists once it holds a shared input: a hash of
// its content identity.
func cacheKey(in scenario.SharedInput) string {
	b, _ := json.Marshal(struct {
		Ref      scenario.FileRef
		Archive  string
		Tree     bool
		Manifest scenario.FileManifest
	}{Ref: scenario.FileRef{SHA256: in.SHA256, SizeBytes: in.SizeBytes}})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func mustBase64(v string) []byte {
	data, err := base64.StdEncoding.DecodeString(v)
	if err != nil {
		panic(err)
	}
	return data
}
