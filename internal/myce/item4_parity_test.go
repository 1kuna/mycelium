package myce_test

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"mycelium/internal/scenario"
)

// Capture on the pinned main with MYCE_ITEM4_CAPTURE set to an empty directory.
// Run the same tests on the candidate with MYCE_ITEM4_COMPARE set to that directory.
func item4ScenarioTrace(t *testing.T, open scenario.Open) scenario.Open {
	t.Helper()
	capture, compare := os.Getenv("MYCE_ITEM4_CAPTURE"), os.Getenv("MYCE_ITEM4_COMPARE")
	if capture == "" && compare == "" {
		return open
	}
	// These replays run serially. Keep generated IDs in creation order because
	// the scheduler uses them to break exact ties, including fan-out pieces.
	original := rand.Reader
	rand.Reader = &item4Random{fallback: original}
	t.Cleanup(func() { rand.Reader = original })
	traces := map[string]*item4Trace{}
	t.Cleanup(func() {
		for _, trace := range traces {
			path := fmt.Sprintf("%s-%03d.jsonl", t.Name(), trace.index)
			if capture != "" {
				if err := os.WriteFile(filepath.Join(capture, path), trace.log.Bytes(), 0600); err != nil {
					t.Error(err)
				}
			}
			if compare != "" {
				want, err := os.ReadFile(filepath.Join(compare, path))
				if err != nil {
					t.Error(err)
					continue
				}
				gotLines, wantLines := bytes.Split(trace.log.Bytes(), []byte("\n")), bytes.Split(want, []byte("\n"))
				for i := range min(len(gotLines), len(wantLines)) {
					if !bytes.Equal(gotLines[i], wantLines[i]) {
						t.Errorf("%s record %d\nmain: %s\n got: %s", path, i+1, wantLines[i], gotLines[i])
						break
					}
				}
				if len(gotLines) != len(wantLines) {
					t.Errorf("%s: main has %d records, candidate has %d", path, len(wantLines)-1, len(gotLines)-1)
				}
			}
		}
	})
	return func(root string, clock *scenario.Clock) (scenario.Backend, error) {
		b, err := open(root, clock)
		if err != nil {
			return b, err
		}
		trace := traces[root]
		if trace == nil {
			trace = &item4Trace{root: root, index: len(traces) + 1, labels: map[string]string{}}
			traces[root] = trace
		}
		handler := b.Handler
		trace.record(clock, "open", nil)
		b.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			trace.serve(t, clock, handler, w, r)
		})
		tick := b.Tick
		b.Tick = func() error {
			err := tick()
			trace.record(clock, "tick", fmt.Sprint(err))
			return err
		}
		return b, nil
	}
}

type item4Trace struct {
	mu     sync.Mutex
	log    bytes.Buffer
	root   string
	index  int
	labels map[string]string
	fences int
}

type item4Random struct {
	sequence atomic.Uint32
	fallback io.Reader
}

func (r *item4Random) Read(p []byte) (int, error) {
	if len(p) != 16 {
		return r.fallback.Read(p)
	}
	binary.BigEndian.PutUint32(p, 0x65f31000+r.sequence.Add(1))
	copy(p[4:], "myce-fixture")
	return len(p), nil
}

func (tr *item4Trace) record(clock *scenario.Clock, path string, data any) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.append(clock, path, data)
}

func (tr *item4Trace) append(clock *scenario.Clock, path string, data any) {
	dataJSON, err := json.Marshal([]any{clock.Now(), path, data})
	if err != nil {
		panic(err)
	}
	line := strings.ReplaceAll(string(dataJSON), tr.root, "<fixture>")
	for _, id := range slices.Sorted(maps.Keys(tr.labels)) {
		line = strings.ReplaceAll(line, id, tr.labels[id])
		// One fan-out fixture publishes the job ID as its output bytes.
		line = strings.ReplaceAll(line, fmt.Sprintf("%x", sha256.Sum256([]byte(id))), "<hash:"+tr.labels[id]+">")
	}
	tr.log.WriteString(line + "\n")
}

func (tr *item4Trace) serve(t *testing.T, clock *scenario.Clock, handler http.Handler, w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	switch {
	case path == "/api/jobs", path == "/api/wait", path == "/api/status",
		strings.HasPrefix(path, "/api/jobs/"), strings.HasPrefix(path, "/api/workers/"):
	default:
		handler.ServeHTTP(w, r)
		return
	}
	if r.Header.Get("Accept-Encoding") == "gzip" {
		r.Header.Del("Accept-Encoding")
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Error(err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, r)
	// The cancellation scenario intentionally races delivery with cancellation.
	// Its assertion covers the client error and the subsequent custody reads.
	if path == "/api/wait" && r.Context().Err() != nil {
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
		return
	}
	var data any
	if err := json.Unmarshal(rec.Body.Bytes(), &data); err != nil {
		data = strings.TrimSpace(rec.Body.String())
	}
	tr.mu.Lock()
	bindPiece := func(v any) {
		job := item4Fields(v, "id", "batch")
		id, _ := job["id"].(string)
		batch := item4Fields(job["batch"], "parent", "pieces")
		parent, _ := batch["parent"].(string)
		pieces := item4Array(batch["pieces"])
		if id != "" && tr.labels[id] == "" && tr.labels[parent] != "" && len(pieces) == 1 {
			tr.labels[id] = fmt.Sprintf("%s/piece:%s", tr.labels[parent], item4Fields(pieces[0], "key")["key"])
		}
	}
	bindPiece(data)
	if path == "/api/jobs" && r.Method == http.MethodPost && rec.Code/100 == 2 {
		var spec scenario.Spec
		if err := json.Unmarshal(body, &spec); err != nil {
			t.Error(err)
		}
		if j, ok := data.(map[string]any); ok {
			if id, ok := j["id"].(string); ok && tr.labels[id] == "" {
				tr.labels[id] = fmt.Sprintf("<job:%s:%d>", spec.SubmissionKey, len(tr.labels)+1)
			}
		}
	}
	if path == "/api/workers/checkin" {
		if m, ok := data.(map[string]any); ok {
			bindPiece(m["job"])
			for _, attempt := range item4Array(m["attempts"]) {
				bindPiece(item4Fields(attempt, "job")["job"])
			}
			for _, recipe := range item4Array(m["environment_plan"]) {
				launch := item4Fields(recipe, "launch")["launch"]
				fields := item4Fields(launch, "attempt")
				if fence, ok := fields["attempt"].(string); ok && fence != "" && tr.labels[fence] == "" {
					tr.fences++
					tr.labels[fence] = fmt.Sprintf("<preparation:%d>", tr.fences)
				}
			}
		}
	}
	var request json.RawMessage
	if json.Valid(body) {
		request = body
	}
	tr.append(clock, r.Method+" "+r.URL.RequestURI(), []any{rec.Code, item4Decision(path, data), request})
	tr.mu.Unlock()
	for key, values := range rec.Header() {
		w.Header()[key] = values
	}
	w.WriteHeader(rec.Code)
	_, _ = w.Write(rec.Body.Bytes())
}

func item4Array(v any) []any {
	a, _ := v.([]any)
	return a
}

func item4Fields(v any, keys ...string) map[string]any {
	m := make(map[string]any)
	data, _ := v.(map[string]any)
	for _, key := range keys {
		if value, ok := data[key]; ok {
			m[key] = value
		}
	}
	return m
}

func item4Job(v any) map[string]any {
	job := item4Fields(v, "id", "state", "attempt", "machine", "session", "allocated_devices", "memory",
		"reason", "diagnostic_code", "hold", "next", "expires", "preparation", "priority_preemption",
		"started_at", "release_confirmed", "release_pending", "stop_at", "move_reason", "memory_envelope")
	if m, ok := v.(map[string]any); ok {
		if copies, ok := m["copies"]; ok {
			var receipts []any
			for _, copy := range item4Array(copies) {
				receipts = append(receipts, item4Fields(copy, "attempt", "machine", "session", "release_confirmed", "release_pending", "reason"))
			}
			job["copies"] = receipts
		}
	}
	return job
}

func item4Decision(path string, data any) any {
	m, ok := data.(map[string]any)
	if !ok || m["error"] != nil {
		return data
	}
	switch {
	case path == "/api/workers/checkin":
		reply := item4Fields(m, "attempt_protocol", "hold", "owner_freeze", "publication_release", "stop", "kill", "leave",
			"user_cancel", "grace_seconds", "priority_stop", "preparation_stop_at", "environment_plan", "admission_blocked")
		if m["job"] != nil {
			reply["job"] = item4Job(m["job"])
		}
		var directives []any
		for _, entry := range item4Array(m["attempts"]) {
			d := item4Fields(entry, "id", "attempt", "session", "hold", "stop", "kill", "user_cancel",
				"grace_seconds", "save_and_exit", "move_reason", "priority_stop")
			if j := item4Fields(entry, "job")["job"]; j != nil {
				d["job"] = item4Job(j)
			}
			directives = append(directives, d)
		}
		reply["attempts"] = directives
		return reply
	case path == "/api/wait" || path == "/api/status":
		var jobs []any
		for _, j := range item4Array(m["jobs"]) {
			row := item4Job(j)
			// Main's compact and wait text came from different inputs.
			// Canonical holds are compared on the keyed reads below.
			for _, key := range []string{"reason", "hold", "diagnostic_code", "next"} {
				delete(row, key)
			}
			jobs = append(jobs, row)
		}
		return jobs
	case strings.HasPrefix(path, "/api/jobs") && m["id"] != nil:
		job := item4Job(m)
		hold := item4Fields(job["hold"], "kind", "scope", "owner", "reason", "clears", "expires", "next", "detail")
		if m["state"] == "queued" && len(hold) != 0 {
			// Start-budget text moved to its own field.
			if detail, ok := hold["detail"].(string); ok && strings.Contains(detail, "s left to start") {
				if i := strings.LastIndex(detail, "; "); i >= 0 {
					hold["detail"] = detail[:i]
				} else {
					delete(hold, "detail")
				}
			}
			delete(job, "reason")
			job["hold"] = hold
		}
		if m["state"] == "paused" && len(hold) != 0 {
			switch hold["kind"] {
			case "checkpoint_floor_missing", "model_snapshot_resume_missing", "native_isolation_setup":
				hold["kind"] = "needs_owner"
			}
			delete(job, "diagnostic_code")
			job["hold"] = hold
		}
		return job
	default:
		return data
	}
}

func TestItem4Replay(t *testing.T) {
	script := scenario.Script{
		Machines: []scenario.ScriptMachine{
			{ID: "gpu", Kind: "cuda", Cores: 8, RAM: 32, Cards: []scenario.ScriptCard{{Backend: "cuda", GB: 16}}, Slots: 2, Sampled: true, Measured: true},
		},
		Steps: []scenario.ScriptStep{
			{Op: "beat"},
			{Op: "submit", Label: "train", Job: &scenario.ScriptJob{Work: "measured", Project: "fixture", Backend: "cuda", PeakRAM: 6, PeakCard: 5, Seconds: 2}},
			{Op: "beat"}, {Op: "beat"}, {Op: "beat"}, {Op: "beat"},
			{Op: "owners", Machine: "gpu", GB: 24},
			{Op: "beat"},
			{Op: "submit", Label: "wait", Job: &scenario.ScriptJob{Work: "measured", Project: "fixture", Backend: "cuda", MinHostGB: 12, PeakRAM: 14, PeakCard: 5, Seconds: 2}},
			{Op: "beat"},
			{Op: "owners", Machine: "gpu", GB: 0},
			{Op: "beat"}, {Op: "beat"}, {Op: "beat"}, {Op: "beat"},
		},
	}
	open := item4ScenarioTrace(t, openScenarioQueue)
	var handler http.Handler
	offers := 0
	var ids []string
	read := func(method, path string, body []byte) map[string]any {
		t.Helper()
		req := httptest.NewRequest(method, path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+scenario.Token)
		reply := httptest.NewRecorder()
		handler.ServeHTTP(reply, req)
		var decoded map[string]any
		if reply.Code != 200 || json.Unmarshal(reply.Body.Bytes(), &decoded) != nil {
			t.Fatalf("%s %s: %d %s", method, path, reply.Code, reply.Body.String())
		}
		return decoded
	}
	trace, err := scenario.Replay(t.Context(), t.TempDir(), func(root string, clock *scenario.Clock) (scenario.Backend, error) {
		backend, err := open(root, clock)
		handler = backend.Handler
		return backend, err
	}, script, scenario.ReplayOptions{
		Observe: func(path string, _, reply any) {
			if path == "/api/jobs" {
				ids = append(ids, reply.(*scenario.Job).ID)
			}
			if path == "/api/workers/checkin" {
				for _, d := range reply.(*scenario.Reply).Attempts {
					if d.Job != nil {
						offers++
					}
				}
				if len(ids) == 0 {
					return
				}
				view := read("GET", "/api/status?detail=full", nil)
				compact := read("GET", "/api/status", nil)
				request, _ := json.Marshal(map[string]any{"ids": ids})
				wait := read("POST", "/api/wait", request)
				for _, id := range ids {
					detail := read("GET", "/api/jobs/"+id, nil)
					if detail["state"] != "queued" || detail["plan_age_seconds"] == nil {
						continue
					}
					hold := detail["hold"].(map[string]any)
					for i, rows := range []any{view["jobs"], wait["jobs"], compact["jobs"]} {
						for _, row := range item4Array(rows) {
							got := row.(map[string]any)
							if got["id"] != id {
								continue
							}
							if i < 2 && !reflect.DeepEqual(got["hold"], hold) {
								t.Fatalf("job %s hold differs: %v vs %v", id, got["hold"], hold)
							}
							if i == 2 && (got["next"] != hold["next"] || !strings.HasPrefix(got["reason"].(string), detail["reason"].(string))) {
								t.Fatalf("job %s compact reason differs: %v", id, got)
							}
						}
					}
				}
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(trace.Refused) != 0 || offers < 2 || trace.Fill.Done != 2 {
		t.Fatalf("expected both measured runs to be offered and completed: offers=%d trace=%+v", offers, trace)
	}
}
