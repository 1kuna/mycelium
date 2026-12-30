package cli

import (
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
	mu              sync.Mutex
	jobs            map[string]*contract.Job
	keys            map[string]string
	logs            map[string][]contract.Log
	ledger          map[string][]contract.LedgerEntry
	blobs           map[string][]byte
	uploadSizes     map[string]int64
	finish          func(j *contract.Job)
	interruptUpload bool
	resolveEligible bool
	waitFailure     int // a wait reply status other than 200
	cancel          contract.Cancellation
	status          contract.CompactStatus
	health          contract.HealthReport
	requests        []string
	bodies          map[string]string

	resolveReferenceChecked bool
}

func newFake(t *testing.T) (*fakeAPI, string) {
	f := &fakeAPI{jobs: map[string]*contract.Job{}, keys: map[string]string{}, logs: map[string][]contract.Log{},
		ledger: map[string][]contract.LedgerEntry{}, blobs: map[string][]byte{}, uploadSizes: map[string]int64{}, bodies: map[string]string{}}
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
	case route == contract.RouteHealth:
		send(w, f.health)
	case route == "POST /api/submissions":
		var lookup contract.SubmissionLookup
		json.Unmarshal(body, &lookup)
		j := f.jobs[f.keys[lookup.Key]]
		switch {
		case j == nil || j.Spec.Project != lookup.Project:
			refuse(w, http.StatusNotFound, contract.CodeJobUnknown)
		case contract.SubmissionFingerprint(j.Spec) != lookup.Fingerprint:
			refuse(w, http.StatusConflict, "submission_key_conflict")
		default:
			send(w, j)
		}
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
	case route == "POST /api/wait" && f.waitFailure != 0:
		refuse(w, f.waitFailure, "request_failed")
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
			reply.Jobs = append(reply.Jobs, contract.WaitState{ID: j.ID, Attempt: j.Attempt, State: j.State, ExitCode: reportedExit(*j), Logs: j.Spec.Logs, StartedAt: j.StartedAt, Reason: j.Reason, Next: j.Next, Hold: j.Hold, PieceHolds: j.PieceHolds, Stall: j.Stall, Revision: j.Revision})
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
			if entries, ok := f.ledger[j.ID]; ok {
				end := len(entries)
				send(w, contract.LedgerPage{Entries: entries, HighWater: end, Next: end})
				return
			}
			switch r.URL.RawQuery {
			case "":
				send(w, contract.LedgerPage{Entries: []contract.LedgerEntry{{Sequence: 1, Kind: "submitted"}}, HighWater: 102, Next: 1, HasMore: true})
			case "after=1&high_water=102":
				send(w, contract.LedgerPage{Entries: []contract.LedgerEntry{{Sequence: 102, Kind: "state", Reason: "newest entry"}}, HighWater: 102, Next: 102})
			default:
				http.Error(w, "incorrect ledger cursor", http.StatusBadRequest)
			}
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
		ref, ok := contract.DeclaredUpload(r.Header.Get("Upload-Metadata"), r.Header.Get("Upload-Length"))
		if !ok {
			refuse(w, http.StatusBadRequest, "file_upload_invalid")
			return
		}
		f.uploadSizes[ref.SHA256] = ref.SizeBytes
		w.WriteHeader(201)
	case len(parts) == 4 && parts[2] == "uploads" && r.Method == "HEAD":
		if _, done := f.blobs[parts[3]]; done {
			w.WriteHeader(404)
			return
		}
		w.Header().Set("Upload-Offset", "0")
		w.Header().Set("Upload-Length", strconv.FormatInt(f.uploadSizes[parts[3]], 10))
	case len(parts) == 4 && parts[2] == "uploads" && r.Method == "PATCH":
		if f.interruptUpload {
			refuse(w, http.StatusConflict, "file_upload_interrupted")
			return
		}
		f.blobs[parts[3]] = body
		w.Header().Set("X-Myce-Verified-Upload", parts[3])
		w.WriteHeader(204)
	case parts[1] == "hosts" && r.Method == "GET":
		send(w, contract.HostState{Machine: parts[2], Quiescent: true})
	case parts[1] == "notify":
		send(w, map[string]any{"ok": true, "route": route})
	case route == "GET /api/policy":
		send(w, map[string]any{"revision": 3, "yaml": "tiers: [[production], ['*']]\n"})
	case route == "GET /api/extensions/fixture@1":
		send(w, contract.Extension{Name: "fixture", Version: "1", Digest: strings.Repeat("a", 64)})
	case route == "POST /api/resolve":
		send(w, map[string]any{
			"reference_checked": f.resolveReferenceChecked,
			"targets": []map[string]any{{
				"machine": "m1", "eligible": f.resolveEligible, "target": contract.ExecutionTarget{Platform: "cpu"},
			}},
		})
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
