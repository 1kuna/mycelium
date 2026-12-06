package myce_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"mycelium/internal/myce"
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
	var data any
	if err := json.Unmarshal(rec.Body.Bytes(), &data); err != nil {
		data = strings.TrimSpace(rec.Body.String())
	}
	tr.mu.Lock()
	if path == "/api/jobs" && r.Method == http.MethodPost && rec.Code/100 == 2 {
		var spec scenario.Spec
		if err := json.Unmarshal(body, &spec); err != nil {
			t.Error(err)
		}
		bind := func(j map[string]any, key string) {
			if id, ok := j["id"].(string); ok && tr.labels[id] == "" {
				tr.labels[id] = fmt.Sprintf("<job:%s:%d>", key, len(tr.labels)+1)
			}
		}
		if j, ok := data.(map[string]any); ok {
			bind(j, spec.SubmissionKey)
			if batch, ok := j["batch"].(map[string]any); ok {
				for _, piece := range item4Array(batch["pieces"]) {
					p, _ := piece.(map[string]any)
					bind(p, spec.SubmissionKey)
				}
			}
		}
	}
	if path == "/api/workers/checkin" {
		if m, ok := data.(map[string]any); ok {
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
			jobs = append(jobs, item4Job(j))
		}
		return []any{jobs, m["paused"]}
	case strings.HasPrefix(path, "/api/jobs") && m["id"] != nil:
		return item4Job(m)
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
	offers := 0
	trace, err := scenario.Replay(t.Context(), t.TempDir(), open, script, scenario.ReplayOptions{
		Observe: func(path string, _, reply any) {
			if path == "/api/workers/checkin" {
				for _, d := range reply.(*scenario.Reply).Attempts {
					if d.Job != nil {
						offers++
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

// Competing jobs, stale and silent workers, owner pressure and maintenance.
// Under MYCE_ITEM4_CAPTURE/COMPARE the offers, stops and reads pair with main;
// on every beat the default status and wait print one reason and next action
// per waiting job.
func TestItem4StatusReasons(t *testing.T) {
	gpu := func(label, project, class string) scenario.ScriptStep {
		return scenario.ScriptStep{Op: "submit", Label: label, Job: &scenario.ScriptJob{Work: label, Project: project, Class: class, Backend: "cuda", PeakRAM: 20, PeakCard: 12, Seconds: 3}}
	}
	beats := func(n int) []scenario.ScriptStep { return slices.Repeat([]scenario.ScriptStep{{Op: "beat"}}, n) }
	steps := append([]scenario.ScriptStep{{Op: "beat"}, gpu("a", "one", ""), gpu("b", "two", ""), gpu("c", "one", "production"),
		{Op: "submit", Label: "cpu", Job: &scenario.ScriptJob{Work: "cpu", Project: "two", Cores: 2, PeakRAM: 2, Seconds: 2}},
		{Op: "beat"}, {Op: "stale", Machine: "gpu", N: 2}, {Op: "owners", Machine: "gpu", GB: 24}, {Op: "disable", Machine: "cpu"}},
		beats(2)...)
	steps = append(append(steps, scenario.ScriptStep{Op: "silence", Machine: "gpu", N: 3}, scenario.ScriptStep{Op: "enable", Machine: "cpu"}), beats(4)...)
	steps = append(append(steps, scenario.ScriptStep{Op: "owners", Machine: "gpu", GB: 0}), beats(10)...)
	script := scenario.Script{Steps: steps, Machines: []scenario.ScriptMachine{
		{ID: "gpu", Kind: "cuda", Cores: 8, RAM: 32, Cards: []scenario.ScriptCard{{Backend: "cuda", GB: 16}}, Slots: 2, Sampled: true, Measured: true},
		{ID: "cpu", Kind: "cpu", Cores: 4, RAM: 16, Sampled: true},
	}}
	traced := item4ScenarioTrace(t, openScenarioQueue)
	waited := 0
	open := func(root string, clock *scenario.Clock) (scenario.Backend, error) {
		b, err := traced(root, clock)
		tick := b.Tick
		b.Tick = func() error {
			if err := tick(); err != nil {
				return err
			}
			var view myce.CompactStatus
			if err := item4Read(b.Handler, http.MethodGet, "/api/status", nil, &view); err != nil {
				return err
			}
			var ids []string
			for _, j := range view.Jobs {
				if j.State == "queued" {
					ids = append(ids, j.ID)
				}
			}
			if len(ids) == 0 {
				return nil
			}
			var reply myce.WaitReply
			if err := item4Read(b.Handler, http.MethodPost, "/api/wait", myce.WaitRequest{IDs: ids}, &reply); err != nil {
				return err
			}
			for i, j := range reply.Jobs {
				row := view.Jobs[slices.IndexFunc(view.Jobs, func(c myce.CompactJob) bool { return c.ID == ids[i] })]
				// Status adds a production start window's remaining time.
				reason, next, _ := strings.Cut(j.Reason, "; next: ")
				if j.State == "queued" && (reason == "" || next == "" || next != row.Next || !strings.HasPrefix(row.Reason, reason)) {
					return fmt.Errorf("status %q next %q, wait %q", row.Reason, row.Next, j.Reason)
				}
				waited++
			}
			return nil
		}
		return b, err
	}
	if _, err := scenario.Replay(t.Context(), t.TempDir(), open, script, scenario.ReplayOptions{}); err != nil {
		t.Fatal(err)
	}
	if waited == 0 {
		t.Fatal("no job waited, so no reason was compared")
	}
}

func item4Read(h http.Handler, method, path string, in, out any) error {
	body, _ := json.Marshal(in)
	r := httptest.NewRequest(method, path, bytes.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+scenario.Token)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		return fmt.Errorf("%s %s: %d %s", method, path, w.Code, w.Body.String())
	}
	return json.Unmarshal(w.Body.Bytes(), out)
}
