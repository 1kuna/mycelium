// Package api is the queue's HTTP surface: every route in contract/paths.go
// over contract.Queue, the status document and page, health alerts and
// completion webhooks.
//
// The handler accepts additive worker report fields, decodes consumer and
// operator requests strictly, and keeps private causes out of the public
// error envelope. It never holds the queue lock itself.
package api

import (
	"bytes"
	"cmp"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"maps"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
)

// Options configures the handler. Join, Fleet and Dev are mounted only when
// set; Resolve and Portability likewise.
type Options struct {
	FeedbackDir     string // private inbox on the storage authority
	Pipeline        contract.PipelineControl
	CheckinHints    contract.CheckinHints
	Cluster         *contract.QueueCluster
	WorkerTransfer  contract.WorkerTransfer
	Token           string
	Fingerprint     string // pinned joining identity, echoed by /api/ping
	Resolve         contract.AdviceFunc
	Portability     contract.AdviceFunc
	Join            http.Handler                                                            // /api/invites, /api/invites/redeem (package install)
	Fleet           http.Handler                                                            // /api/fleet/* (package install)
	Attach          http.Handler                                                            // /api/attach/* (package install)
	Attached        func(ctx context.Context, bearer string) (machine string, removed bool) // whose credential it is
	Dev             http.Handler                                                            // /api/dev/* in myce dev only
	Bodies          *Bodies                                                                 // who lends, when a caller outside must withdraw one
	Local           *contract.CompactLocal
	Release         string      // queue release, shown as queue_release in status
	Queue           string      // this queue's own ID (contract.QueueHeader)
	Replaced        func() bool // the queue's executable changed since it started
	NotifyAllow     []string    // --notify-allow: host names, addresses and CIDRs a receiver may use besides public HTTPS
	RecordRetention func() contract.RecordRetentionHealth
	QueueBackup     func() contract.QueueBackupHealth
	FileCopies      func() contract.FileCopiesHealth
}

// maxBody bounds one request body the handler decodes whole in memory. It
// keeps one request from exhausting the queue's memory; inline extension
// and environment files above it travel through the file store
// (files_ref) instead. Streamed bodies (tus PATCH) never pass through it:
// package files writes them to disk as they arrive.
const maxBody = contract.RequestBodyLimit

// Handler serves every route. q is the queue authority, b the file store.
func Handler(q contract.Queue, b contract.Blobs, o Options) http.Handler {
	if o.Bodies == nil {
		o.Bodies = NewBodies()
	}
	s := &server{bodies: o.Bodies, q: q, blobs: b.Handler(), o: o, mux: http.NewServeMux(), hub: &hub{q: q}, dest: parseAllow(o.NotifyAllow)}
	s.routes()
	return s
}

type server struct {
	bodies *Bodies
	q      contract.Queue
	blobs  http.Handler
	o      Options
	mux    *http.ServeMux
	hub    *hub
	dest   destinations
	prog   progress

	probes sync.Map // waiting resolve calls: chan struct{} -> machine -> unchecked tools
}

// untracked routes make no queue call, or hold a request open for reasons
// other than the queue (long-polls and byte streams). Counting them would
// make a quiet download look like a stalled queue to the client's
// queue_stalled rule.
var untracked = []string{contract.RoutePing, contract.RouteWait, contract.RouteCheckinHint, contract.RouteLaunch, contract.RoutePrefetch, contract.RouteDetails, contract.RouteBodies, filesPrefix, contract.RouteFeedback}

// filesPrefix is every file route; package files serves them all.
const filesPrefix = "/api/files/"

// failure carries a request's private failure cause back to ServeHTTP,
// which logs it for the operator without the fleet token.
type failure struct {
	http.ResponseWriter
	cause error
}

func (f *failure) Unwrap() http.ResponseWriter { return f.ResponseWriter }

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f := &failure{ResponseWriter: w}
	w = f
	defer func() {
		if f.cause != nil {
			cause := f.cause.Error()
			if s.o.Token != "" {
				cause = strings.ReplaceAll(cause, s.o.Token, "[fleet token]")
			}
			log.Printf("api: request failed: %s", cause)
		}
	}()
	if s.o.Queue != "" {
		w.Header().Set(contract.QueueHeader, s.o.Queue)
		if meant := r.Header.Get(contract.QueueHeader); meant != "" && meant != s.o.Queue {
			fail(w, &contract.APIError{Status: http.StatusMisdirectedRequest, Code: "queue_mismatch", Message: "this is queue " + s.o.Queue + ", and the request is for queue " + meant})
			return
		}
	}
	if r.URL.Path != contract.RouteRedeem[len("POST "):] && r.URL.Path != contract.RouteClaim[len("POST "):] && !(s.o.Attach != nil && attachOpen(r.URL.Path)) && !s.authorized(r) {
		ok, removed := s.attachedMachine(w, r)
		if removed {
			fail(w, refusal(http.StatusUnauthorized, contract.CodeMachineRemoved))
			return
		}
		if ok {
			s.route(w, r)
			return
		}
		if r.URL.Path == "/" {
			w.Header().Set("WWW-Authenticate", `Basic realm="Mycelium", charset="UTF-8"`)
		}
		fail(w, refusal(http.StatusUnauthorized, contract.CodeAuthRequired))
		return
	}
	s.route(w, r)
}

// route serves a request whose sender may make it.
func (s *server) route(w http.ResponseWriter, r *http.Request) {
	_, pattern := s.mux.Handler(r)
	if pattern == "" {
		s.unrouted(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/api/workers/") && r.Header.Get(contract.WorkerProtocolHeader) != contract.WorkerProtocol {
		fail(w, refusal(http.StatusUpgradeRequired, "worker_protocol_mismatch"))
		return
	}
	if !slices.Contains(untracked, pattern) && !checkingTools(pattern, r) && r.URL.Path != contract.RouteArtifact[len("GET "):] {
		done := s.prog.begin()
		defer done()
	}
	s.mux.ServeHTTP(w, r) // matches again, setting the path values
}

// unrouted answers a path no pattern matches: 405 when another method would
// match it, else 404, both in the error envelope.
func (s *server) unrouted(w http.ResponseWriter, r *http.Request) {
	var allow []string
	for _, m := range []string{http.MethodGet, http.MethodPost, http.MethodPut} {
		probe := r.Clone(r.Context())
		probe.Method = m
		if _, p := s.mux.Handler(probe); p != "" {
			allow = append(allow, m)
		}
	}
	if len(allow) == 0 {
		fail(w, refusal(http.StatusNotFound, "route_unknown"))
		return
	}
	w.Header().Set("Allow", strings.Join(allow, ", "))
	fail(w, &contract.APIError{Status: http.StatusMethodNotAllowed, Code: "request_method_invalid", Message: "method must be " + strings.Join(allow, " or ") + " for " + r.URL.Path})
}

// authorized checks the fleet token: Bearer everywhere, and HTTP Basic with
// user myce for the status page and status document (browsers).
func (s *server) authorized(r *http.Request) bool {
	credential, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if r.Method == http.MethodGet && (r.URL.Path == "/" || r.URL.Path == "/api/status") {
		if user, password, ok := r.BasicAuth(); ok && user == "myce" {
			credential, bearer = password, true
		}
	}
	return bearer && s.o.Token != "" && subtle.ConstantTimeCompare([]byte(credential), []byte(s.o.Token)) == 1
}

func attachOpen(path string) bool {
	return path == "/api/attach/knock" || path == "/api/attach/pair"
}

// attachedMachine admits an attached computer's own credential to what a
// worker needs and nothing else: it can't submit, list, read or cancel jobs,
// change policy, speak for another machine, or publish an environment that
// other machines would run. Files are named by SHA-256, so it reads only
// what a job it was given names.
func (s *server) attachedMachine(w http.ResponseWriter, r *http.Request) (ok, removed bool) {
	bearer, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || s.o.Attached == nil || r.TLS == nil {
		return false, false
	}
	machine, removed := s.o.Attached(r.Context(), bearer)
	if machine == "" || removed || !workerRoute(r.Method, r.URL.Path) {
		return false, removed
	}
	if r.URL.Path == "/api/attach/self" {
		r.Header.Set("X-Myce-Attached", machine)
		return true, false
	}
	if strings.HasSuffix(r.URL.Path, "/leave") { // the path names the machine
		return r.URL.Path == "/api/workers/"+machine+"/leave", false
	}
	if !strings.HasPrefix(r.URL.Path, "/api/workers/") && r.URL.Path != "/api/bodies" && r.URL.Path != "/api/files/holdings" {
		return true, false
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var claimed struct {
		Machine string `json:"machine"`
	}
	if err != nil || json.Unmarshal(data, &claimed) != nil || claimed.Machine != machine {
		return false, false
	}
	r.Body = io.NopCloser(bytes.NewReader(data))
	return true, false
}

func workerRoute(method, path string) bool {
	switch path {
	case "/api/attach/self": // its own facts, and giving up its own access
		return method == http.MethodGet || method == http.MethodDelete
	case "/api/ping", "/api/fleet/release", "/api/fleet/artifact":
		return method == http.MethodGet
	case "/api/bodies": // what it lends; reading who lends is for homes
		return method == http.MethodPost || method == http.MethodDelete
	case "/api/files/preflight", "/api/files/input-claims", "/api/files/holdings":
		return method == http.MethodPost
	}
	if strings.HasPrefix(path, "/api/workers/") {
		return method == http.MethodPost
	}
	for _, p := range []string{"/api/files/blobs/", "/api/files/checkpoint/resume/", "/api/files/holders/", "/api/files/environment-images/"} {
		if strings.HasPrefix(path, p) {
			return method == http.MethodGet || method == http.MethodHead
		}
	}
	return strings.HasPrefix(path, "/api/files/uploads/")
}

// ---- progress: GET /api/ping's queue_progress --------------------------

// progress counts queue calls in flight (waiting) and finished (releases).
// A client whose call is slow sees releases rise while the queue works; a
// stalled queue shows waiting calls and no releases. Read without any lock.
type progress struct {
	releases atomic.Uint64
	waiting  atomic.Int64
	mu       sync.Mutex
	recent   [512]time.Duration // latencies of the last finished calls
	next     int
	filled   bool
}

func (p *progress) begin() func() {
	start := time.Now()
	p.waiting.Add(1)
	return func() {
		took := time.Since(start)
		p.mu.Lock()
		p.recent[p.next] = took
		p.next = (p.next + 1) % len(p.recent)
		p.filled = p.filled || p.next == 0
		p.mu.Unlock()
		p.waiting.Add(-1)
		p.releases.Add(1)
	}
}

func (p *progress) read() contract.QueueProgress {
	p.mu.Lock()
	n := p.next
	if p.filled {
		n = len(p.recent)
	}
	lat := slices.Clone(p.recent[:n])
	p.mu.Unlock()
	out := contract.QueueProgress{Releases: p.releases.Load(), Waiting: max(0, p.waiting.Load())}
	if len(lat) > 0 {
		slices.Sort(lat)
		out.P99MS = float64(lat[(len(lat)*99)/100]) / float64(time.Millisecond)
	}
	return out
}

// ---- decoding and replies -----------------------------------------------

// readBody reads the whole body, answering the size refusal itself.
func readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		fail(w, &contract.APIError{Status: http.StatusRequestEntityTooLarge, Code: "request_too_large", Message: "request body exceeds " + strconv.Itoa(maxBody>>20) + " MiB; send large files through the file store"})
		return nil, false
	case err != nil:
		fail(w, refusal(http.StatusBadRequest, contract.CodeRequestInvalid))
		return nil, false
	}
	return data, true
}

// decode reads one JSON object with known fields only. It answers the
// refusal itself and reports false when the body is unusable.
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	return decodeWith(w, r, v, strictJSON, messages[contract.CodeRequestInvalid])
}

// decodeWorker accepts additive fields so reports still reconcile custody
// during rolling updates. Known fields still have to decode and validate.
func decodeWorker(w http.ResponseWriter, r *http.Request, v any) bool {
	return decodeWith(w, r, v, json.Unmarshal, "body must be one JSON object with valid field types")
}

func decodeWith(w http.ResponseWriter, r *http.Request, v any, parse func([]byte, any) error, message string) bool {
	data, ok := readBody(w, r)
	if !ok {
		return false
	}
	err := parse(data, v)
	if err == nil {
		return true
	}
	e := refusal(http.StatusBadRequest, contract.CodeRequestInvalid)
	e.Message = message
	e.Field = unknownField(err)
	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &typeErr) && typeErr.Field != "" {
		e.Field = typeErr.Field
	}
	fail(w, e)
	return false
}

func strictJSON(data []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if d.More() {
		return errors.New("body holds more than one JSON value")
	}
	return nil
}

func unknownField(err error) string {
	const marker = `unknown field "`
	s := err.Error()
	if i := strings.Index(s, marker); i >= 0 {
		s = s[i+len(marker):]
		if j := strings.IndexByte(s, '"'); j >= 0 {
			return s[:j]
		}
	}
	return ""
}

func reply(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// messages are the public texts of the codes this package writes itself. A
// Queue refusal carries its own message.
var messages = map[string]string{
	contract.CodeRequestInvalid:     "body must be one JSON object with known fields and valid field types",
	contract.CodeAuthRequired:       "authentication requires a valid fleet token",
	contract.CodeRequestStale:       "attempt or input custody is stale; refresh before retrying",
	contract.CodeSubmissionInvalid:  "submission key must be 1-128 characters from A-Z, a-z, 0-9, dot, underscore, colon or hyphen",
	contract.CodeJobUnknown:         "job is unknown",
	contract.CodePolicyRevision:     "policy revision changed",
	"route_unknown":                 "route is unknown",
	"request_failed":                "request failed",
	"feedback_invalid":              "provide one short report with outcome, observed behavior and impact; see myce feedback --help",
	"feedback_unavailable":          "feedback inbox is unavailable; keep the pending report and retry",
	"status_unavailable":            "queue status could not be read",
	"worker_protocol_mismatch":      "the v7 worker protocol is required; upgrade the worker to this queue's release",
	"completion_target_invalid":     "notify requires a registered target name",
	"job_logs_invalid_cursor":       "log cursor must be a nonnegative integer",
	"job_ledger_cursor_invalid":     "invalid ledger pagination",
	"status_query_invalid":          "status query is invalid: sections, jobs, detail, project, since, limit or before",
	"wait_capacity_exceeded":        "wait requires 1..256 IDs",
	"job_spec_invalid":              "input claim requires project and file",
	"notify_receiver_invalid":       "a project and a receiver name of letters, digits, - or _ are required, with an HTTPS URL (plain HTTP only to an operator-allowed host) without credentials or a fragment",
	"policy_invalid":                "policy or expected_revision is invalid; export the current policy before editing",
	"host_control_invalid":          "host control request is invalid",
	"advice_unavailable":            "this queue does not offer that advice",
	contract.CodeFileStoreCapacity:  "the file store has no room above the disk floor",
	contract.CodeNoQualifiedTarget:  "no qualified target can run this job",
	contract.CodeSubmissionConflict: "submission key is already bound to a different job spec",
}

func refusal(status int, code string) *contract.APIError {
	return &contract.APIError{Status: status, Code: code, Message: messages[code]}
}

// fail writes err in the error envelope. Typed refusals keep their code,
// message and field; ErrStale is 409 request_stale; anything else is a
// private cause and becomes request_failed.
func fail(w http.ResponseWriter, err error) {
	failWith(w, err, nil)
}

func failWith(w http.ResponseWriter, err error, extra map[string]any) {
	var e *contract.APIError
	switch {
	case errors.As(err, &e) && publicCode(e.Code) && e.Status != 0:
	case errors.As(err, &e) && publicCode(e.Code):
		withStatus := *e
		withStatus.Status = http.StatusBadRequest
		e = &withStatus
	case errors.Is(err, contract.ErrStale):
		e = refusal(http.StatusConflict, contract.CodeRequestStale)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		e = refusal(http.StatusServiceUnavailable, "status_unavailable")
	default:
		// The cause stays private to callers but not to the operator.
		if f, ok := w.(*failure); ok {
			f.cause = err
		}
		e = refusal(http.StatusInternalServerError, "request_failed")
	}
	// Encode the refusal itself, so a field a caller recovers with can't be
	// left out here.
	data, _ := json.Marshal(e)
	body := map[string]any{}
	_ = json.Unmarshal(data, &body)
	if e.Message == "" {
		body["error"] = cmp.Or(messages[e.Code], strings.ReplaceAll(e.Code, "_", " "))
	}
	maps.Copy(body, extra)
	if e.RetryAfter > 0 {
		w.Header().Set("Retry-After", strconv.FormatInt(max(1, int64(math.Ceil(e.RetryAfter.Seconds()))), 10))
	}
	w.Header().Set("X-Myce-Error-Code", e.Code)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(e.Status)
	_ = json.NewEncoder(w).Encode(body)
}

// publicCode: lowercase snake_case of at most 64 characters, and never the
// untyped request_failed.
func publicCode(code string) bool {
	if code == "" || code == "request_failed" || len(code) > 64 {
		return false
	}
	for _, r := range code {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '_' {
			return false
		}
	}
	return true
}
