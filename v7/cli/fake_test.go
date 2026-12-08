package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"mycelium/v7/contract"
)

const token = "fleet-secret-0123456789"

// fakeAPI is an in-memory queue behind the consumer routes. Jobs finish
// when a test says so; finish runs on the first wait for a job.
type fakeAPI struct {
	mu       sync.Mutex
	jobs     map[string]*contract.Job
	keys     map[string]string
	logs     map[string][]contract.Log
	blobs    map[string][]byte
	finish   func(j *contract.Job)
	cancel   contract.Cancellation
	status   contract.CompactStatus
	requests []string
	bodies   map[string]string
}

func newFake(t *testing.T) (*fakeAPI, string) {
	f := &fakeAPI{jobs: map[string]*contract.Job{}, keys: map[string]string{}, logs: map[string][]contract.Log{},
		blobs: map[string][]byte{}, bodies: map[string]string{}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv.URL
}

func (f *fakeAPI) put(data string) contract.FileRef {
	sum := sha256.Sum256([]byte(data))
	ref := contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}
	f.blobs[ref.SHA256] = []byte(data)
	return ref
}

func (f *fakeAPI) add(j contract.Job) { f.jobs[j.ID] = &j }

func send(w http.ResponseWriter, v any) { json.NewEncoder(w).Encode(v) }

func refuse(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	send(w, contract.APIError{Code: code, Message: code})
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	body, _ := io.ReadAll(r.Body)
	if len(body) == 0 {
		body = []byte("null")
	}
	route := r.Method + " " + r.URL.Path
	f.requests = append(f.requests, route)
	f.bodies[route] = string(body)
	if r.URL.Path == "/api/ping" {
		send(w, map[string]any{"version": 1, "queue_progress": map[string]float64{"commits": float64(len(f.requests))}})
		return
	}
	if r.Header.Get("Authorization") != "Bearer "+token {
		refuse(w, 401, contract.CodeAuthRequired)
		return
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	switch {
	case route == "POST /api/jobs" || route == "POST /api/jobs/notify":
		var spec contract.Spec
		json.Unmarshal(body, &spec)
		id, ok := f.keys[spec.SubmissionKey]
		if !ok {
			id = fmt.Sprintf("new%029d", len(f.keys)+1)
			f.keys[spec.SubmissionKey] = id
			f.jobs[id] = &contract.Job{ID: id, State: contract.StateQueued, Spec: spec, Revision: 1}
		}
		send(w, f.jobs[id])
	case route == "POST /api/wait":
		var req contract.WaitRequest
		json.Unmarshal(body, &req)
		var reply contract.WaitReply
		for _, id := range req.IDs {
			j := f.find(id)
			if j == nil {
				refuse(w, 404, contract.CodeJobUnknown)
				return
			}
			if f.finish != nil && !j.State.Terminal() {
				f.finish(j)
				j.Revision++
			}
			reply.Jobs = append(reply.Jobs, contract.WaitState{ID: j.ID, State: j.State, Reason: j.Reason, Revision: j.Revision})
		}
		send(w, reply)
	case route == "POST /api/jobs/cancel" || len(parts) == 4 && parts[3] == "cancel":
		send(w, f.cancel)
	case len(parts) >= 3 && parts[1] == "jobs":
		j := f.find(parts[2])
		if j == nil {
			refuse(w, 404, contract.CodeJobUnknown)
			return
		}
		switch {
		case len(parts) == 3:
			send(w, j)
		case parts[3] == "logs":
			after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
			var out []contract.Log
			for _, l := range f.logs[j.ID] {
				if l.Seq > after {
					out = append(out, l)
				}
			}
			send(w, out)
		case parts[3] == "ledger":
			send(w, contract.LedgerPage{Entries: []contract.LedgerEntry{{Sequence: 1, Kind: "submitted"}}, HighWater: 1})
		default: // pause, resume
			send(w, map[string]any{"id": j.ID, "route": parts[3], "body": json.RawMessage(body)})
		}
	case route == "GET /api/status":
		send(w, f.status)
	case len(parts) == 4 && parts[1] == "files" && parts[2] == "blobs":
		b, ok := f.blobs[parts[3]]
		if !ok {
			refuse(w, 404, "file_unknown")
			return
		}
		w.Header().Set("ETag", `"`+parts[3]+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(b)))
		w.Write(b)
	case r.Method == "POST" && r.URL.Path == "/api/files/uploads/":
		w.WriteHeader(201)
	case len(parts) == 4 && parts[2] == "uploads" && r.Method == "HEAD":
		if _, done := f.blobs[parts[3]]; done {
			w.WriteHeader(404)
			return
		}
		w.Header().Set("Upload-Offset", "0")
	case len(parts) == 4 && parts[2] == "uploads" && r.Method == "PATCH":
		f.blobs[parts[3]] = body
		w.WriteHeader(204)
	case parts[1] == "hosts" && r.Method == "GET":
		send(w, contract.HostState{Machine: parts[2], Quiescent: true})
	case parts[1] == "notify":
		send(w, map[string]any{"ok": true, "route": route})
	case route == "GET /api/policy":
		send(w, map[string]any{"revision": 3, "yaml": "tiers: [[production], ['*']]\n"})
	case route == "POST /api/resolve":
		send(w, map[string]any{"targets": []map[string]any{{"machine": "m1", "eligible": false}}})
	default: // host maintenance, parity, policy set, receivers, portability: echo
		send(w, map[string]any{"route": route, "body": json.RawMessage(body)})
	}
}

func (f *fakeAPI) find(id string) *contract.Job {
	for full, j := range f.jobs {
		if strings.HasPrefix(full, id) {
			return j
		}
	}
	return nil
}

// fakeAuthor lowers commands and entries without package author.
func fakeAuthor() Author {
	return Author{
		Command: func(o contract.Overrides, cmd []string, gpu string, cpu int, project, class, name string) (contract.Spec, error) {
			s := contract.Spec{Name: cmpOr(name, cmd[0]), Project: project, Class: class, SubmissionKey: o.Key, Run: contract.RunSpec{Command: cmd}}
			s.Needs.Platform.Required = []string{cmpOr(gpu, "cpu")}
			return s, nil
		},
		Entry: func(ctx context.Context, adapter, entry string, o contract.Overrides) (contract.Submission, error) {
			return contract.Submission{Spec: contract.Spec{Name: entry, Project: "example", SubmissionKey: "entry-key", Args: o.Args}}, nil
		},
		Batch: func(path string) (contract.Submission, error) {
			return contract.Submission{Spec: contract.Spec{Name: "batch", Project: "example", SubmissionKey: "batch-key"}}, nil
		},
		Check: func(path, entry string) error { return nil },
		Init:  func(dir string, o InitOptions) error { return nil },
		Smoke: func(ctx context.Context, adapter, entry, cache string, cmd []string) error { return nil },
	}
}
