package api

import (
	"cmp"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"mycelium/v7/contract"
)

func (s *server) routes() {
	m := s.mux
	m.HandleFunc(contract.RoutePing, s.ping)
	m.HandleFunc(contract.RouteSubmit, s.submit)
	m.HandleFunc(contract.RouteSubmitNotify, s.submit)
	m.HandleFunc(contract.RouteJob, s.job)
	m.HandleFunc(contract.RouteJobLedger, s.ledger)
	m.HandleFunc(contract.RouteJobLogs, s.logs)
	m.HandleFunc(contract.RoutePause, s.pause)
	m.HandleFunc(contract.RouteResume, s.resume)
	m.HandleFunc(contract.RouteCancel, s.cancel)
	m.HandleFunc(contract.RouteCancelKey, s.cancelKey)
	m.HandleFunc(contract.RouteWait, s.wait)
	m.HandleFunc(contract.RouteStatus, s.status)
	m.HandleFunc(contract.RouteStatusPage, s.page)
	s.advice(contract.RouteResolve, s.o.Resolve)
	s.advice(contract.RoutePortability, s.o.Portability)
	m.HandleFunc(contract.RouteExtensionAdd, s.addExtension)
	m.HandleFunc(contract.RouteExtensionGet, s.extension)
	m.HandleFunc(contract.RouteReceiver, s.receiver)

	// The file store owns its bytes, its floor and its preflight.
	m.Handle(contract.RouteUploads, s.blobs)
	m.Handle(contract.RouteBlob, s.blobs)
	m.Handle(contract.RoutePreflight, s.blobs)
	m.HandleFunc(contract.RouteResumeFile, s.resumeFile)
	m.HandleFunc(contract.RouteInputClaim, s.inputClaim)

	m.HandleFunc(contract.RouteCheckin, s.checkin)
	m.HandleFunc(contract.RouteComplete, s.complete)
	m.HandleFunc(contract.RouteCheckpoint, s.checkpoint)
	m.HandleFunc(contract.RouteLogBatch, s.logBatch)
	m.HandleFunc(contract.RouteSleep, s.sleep)
	m.HandleFunc(contract.RouteLeave, s.leave)

	m.HandleFunc(contract.RouteHostOff, s.hostOff)
	m.HandleFunc(contract.RouteHostState, s.hostState)
	m.HandleFunc(contract.RoutePolicyGet, s.policy)
	m.HandleFunc(contract.RoutePolicySet, s.setPolicy)
	m.HandleFunc(contract.RouteParityList, s.parity)
	m.HandleFunc(contract.RouteParityAdd, s.changeParity(false))
	m.HandleFunc(contract.RouteParityDel, s.changeParity(true))

	if s.o.Join != nil {
		m.Handle("/api/invites", s.o.Join)
		m.Handle("/api/invites/", s.o.Join)
	}
	if s.o.Fleet != nil {
		m.Handle("/api/fleet/", s.o.Fleet)
	}
	if s.o.Dev != nil {
		m.Handle("/api/dev/", s.o.Dev)
	}
}

func (s *server) ping(w http.ResponseWriter, r *http.Request) {
	reply(w, map[string]any{"version": 1, "fingerprint": s.o.Fingerprint, "queue_progress": s.prog.read()})
}

// ---- jobs ---------------------------------------------------------------

var (
	submissionKeyPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	targetPattern        = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
)

// validKey decodes a raw submission_key: absent is allowed; anything present
// must be a string of the documented alphabet.
func validKey(raw json.RawMessage) (string, bool) {
	if raw == nil {
		return "", true
	}
	var key string
	if json.Unmarshal(raw, &key) != nil || !submissionKeyPattern.MatchString(key) {
		return "", false
	}
	return key, true
}

func (s *server) submit(w http.ResponseWriter, r *http.Request) {
	var body struct {
		contract.Spec
		Key json.RawMessage `json:"submission_key"`
	}
	if !decode(w, r, &body) {
		return
	}
	key, ok := validKey(body.Key)
	if !ok {
		fail(w, refusal(http.StatusBadRequest, contract.CodeSubmissionInvalid))
		return
	}
	req := contract.SubmitRequest{Spec: body.Spec}
	req.Spec.SubmissionKey = key
	if r.URL.Path == contract.RouteSubmitNotify[len("POST "):] {
		req.NotifyTarget = r.Header.Get(contract.HeaderCompletionTarget)
		if !targetPattern.MatchString(req.NotifyTarget) {
			fail(w, refusal(http.StatusBadRequest, "completion_target_invalid"))
			return
		}
	}
	j, err := s.q.Submit(r.Context(), req)
	if err != nil {
		s.failJob(w, err, "")
		return
	}
	reply(w, j)
}

// jobReply empties spec.run to {} so a GET never echoes the command and its
// environment; the rest of the job is as stored.
type jobReply struct {
	contract.Job
	Spec replySpec `json:"spec"`
}

type replySpec struct {
	contract.Spec
	Run struct{} `json:"run"`
}

func publicJob(j contract.Job) jobReply { return jobReply{Job: j, Spec: replySpec{Spec: j.Spec}} }

func (s *server) job(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	j, err := s.q.Job(r.Context(), id)
	if err != nil {
		s.failJob(w, err, id)
		return
	}
	if r.URL.Query().Get("view") == "wait" && !j.State.Terminal() {
		reply(w, struct {
			ID     string            `json:"id"`
			State  contract.JobState `json:"state"`
			Reason string            `json:"reason,omitempty"`
		}{j.ID, j.State, waitReason(j)})
		return
	}
	reply(w, publicJob(j))
}

// waitReason is the one-line reason a waiting caller prints: the hold's
// reason and its next action, as r6.77's wait view did.
func waitReason(j contract.Job) string {
	if j.Hold == nil {
		return j.Reason
	}
	text := cmp.Or(j.Hold.Reason, j.Hold.Kind)
	if j.Hold.Next != "" {
		text += "; next: " + j.Hold.Next
	}
	return text
}

func (s *server) ledger(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	values := []int{0, -1, 0}
	for i, key := range []string{"after", "high_water", "limit"} {
		if !q.Has(key) {
			continue
		}
		v, err := strconv.Atoi(q.Get(key))
		if err != nil || v < 0 {
			fail(w, refusal(http.StatusBadRequest, "job_ledger_cursor_invalid"))
			return
		}
		values[i] = v
	}
	id := r.PathValue("id")
	page, err := s.q.Ledger(r.Context(), id, values[0], values[1], values[2])
	if err != nil {
		s.failJob(w, err, id)
		return
	}
	if page.Entries == nil {
		page.Entries = []contract.LedgerEntry{}
	}
	reply(w, page)
}

func (s *server) logs(w http.ResponseWriter, r *http.Request) {
	var after int64
	if v := r.URL.Query().Get("after"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			fail(w, refusal(http.StatusBadRequest, "job_logs_invalid_cursor"))
			return
		}
		after = n
	}
	id := r.PathValue("id")
	logs, err := s.q.Logs(r.Context(), id, after)
	if err != nil {
		s.failJob(w, err, id)
		return
	}
	if logs == nil {
		logs = []contract.Log{}
	}
	reply(w, logs)
}

func (s *server) pause(w http.ResponseWriter, r *http.Request) {
	var body contract.PauseJobRequest
	if !decode(w, r, &body) {
		return
	}
	id := r.PathValue("id")
	j, err := s.q.Pause(r.Context(), id, body)
	s.answerJob(w, j, err, id)
}

func (s *server) resume(w http.ResponseWriter, r *http.Request) {
	var body contract.ResumeJobRequest
	if !decode(w, r, &body) {
		return
	}
	id := r.PathValue("id")
	j, err := s.q.Resume(r.Context(), id, body)
	s.answerJob(w, j, err, id)
}

func (s *server) answerJob(w http.ResponseWriter, j contract.Job, err error, id string) {
	if err != nil {
		s.failJob(w, err, id)
		return
	}
	reply(w, j)
}

func (s *server) cancel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	c, err := s.q.Cancel(r.Context(), id)
	if err != nil {
		s.failJob(w, err, id)
		return
	}
	reply(w, c)
}

func (s *server) cancelKey(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Project string          `json:"project"`
		Key     json.RawMessage `json:"submission_key"`
	}
	if !decode(w, r, &body) {
		return
	}
	key, ok := validKey(body.Key)
	if !ok || key == "" {
		fail(w, refusal(http.StatusBadRequest, contract.CodeSubmissionInvalid))
		return
	}
	c, err := s.q.CancelKey(r.Context(), body.Project, key)
	if err != nil {
		s.failJob(w, err, "")
		return
	}
	reply(w, c)
}

// failJob adds the fields r6.77 put beside job_unknown (the cancel-ack
// shape with nulls, error-job-unknown.json) and policy_revision_conflict's
// current revision.
func (s *server) failJob(w http.ResponseWriter, err error, id string) {
	var e *contract.APIError
	if errors.As(err, &e) && e.Code == contract.CodeJobUnknown {
		failWith(w, err, map[string]any{
			"job_id": id, "project": nil, "submission_key": nil, "state": "unknown",
			"will_not_run": nil, "release": nil, "acknowledged_at": nil,
		})
		return
	}
	fail(w, err)
}

// ---- reads and registrations --------------------------------------------

func (s *server) advice(route string, f contract.AdviceFunc) {
	if f == nil {
		return
	}
	s.mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
		body, ok := readBody(w, r)
		if !ok {
			return
		}
		v, err := s.q.View(r.Context())
		if err != nil {
			fail(w, err)
			return
		}
		out, err := f(r.Context(), body, v)
		if err != nil {
			fail(w, err)
			return
		}
		reply(w, out)
	})
}

func (s *server) addExtension(w http.ResponseWriter, r *http.Request) {
	var e contract.Extension
	if !decode(w, r, &e) {
		return
	}
	reg, err := s.q.AddExtension(r.Context(), e)
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, reg)
}

func (s *server) extension(w http.ResponseWriter, r *http.Request) {
	e, err := s.q.Extension(r.Context(), r.PathValue("digest"))
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, e)
}

// receiver registers a project's completion receiver after a canary POST
// gets a 2xx answer. The URL is a secret: never returned or logged.
func (s *server) receiver(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var body contract.Receiver
	if !decode(w, r, &body) {
		return
	}
	project, name := r.PathValue("project"), r.PathValue("name")
	if project == "" || strings.ContainsAny(project, "/\r\n\x00") || !targetPattern.MatchString(name) || s.dest.check(body.URL) != nil {
		fail(w, refusal(http.StatusBadRequest, "notify_receiver_invalid"))
		return
	}
	canary := webhookEvent{ID: "receiver-canary/" + randomID(), State: "canary"}
	if failure := s.dest.post(r.Context(), body.URL, canary); failure != "" {
		fail(w, &contract.APIError{Status: http.StatusUnprocessableEntity, Code: "notify_canary_failed", Message: "canary delivery failed: " + failure + "; the receiver was not registered"})
		return
	}
	if err := s.q.SetReceiver(r.Context(), project, name, body); err != nil {
		fail(w, err)
		return
	}
	reply(w, map[string]string{"project": project, "name": name, "canary": "delivered"})
}

// ---- files --------------------------------------------------------------

// resumeFile serves a checkpoint file to a resuming worker: the same
// verified bytes as the blob route.
func (s *server) resumeFile(w http.ResponseWriter, r *http.Request) {
	r2 := r.Clone(r.Context())
	r2.URL.Path = "/api/files/blobs/" + r.PathValue("hash")
	r2.URL.RawPath = ""
	s.blobs.ServeHTTP(w, r2)
}

// inputClaim answers r6.77 clients that still ask before each upload. Bytes
// are kept by reference, so any claim is good.
func (s *server) inputClaim(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Project string           `json:"project"`
		Class   string           `json:"class,omitempty"`
		File    contract.FileRef `json:"file"`
	}
	if !decode(w, r, &body) {
		return
	}
	if body.Project == "" || !validSHA(body.File.SHA256) || body.File.SizeBytes < 0 {
		fail(w, refusal(http.StatusBadRequest, "job_spec_invalid"))
		return
	}
	reply(w, map[string]any{"id": "claim-" + body.File.SHA256, "project": body.Project, "class": body.Class, "file": body.File})
}

func validSHA(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// ---- workers ------------------------------------------------------------

func (s *server) checkin(w http.ResponseWriter, r *http.Request) {
	var c contract.Checkin
	if !decode(w, r, &c) {
		return
	}
	out, err := s.q.Checkin(r.Context(), c)
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, out)
}

func (s *server) complete(w http.ResponseWriter, r *http.Request) {
	var c contract.AttemptResult
	if decode(w, r, &c) {
		ok(w, s.q.Complete(r.Context(), c))
	}
}

func (s *server) checkpoint(w http.ResponseWriter, r *http.Request) {
	var p contract.CheckpointPublication
	if !decode(w, r, &p) {
		return
	}
	ack, err := s.q.PublishCheckpoint(r.Context(), p)
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, ack)
}

func (s *server) logBatch(w http.ResponseWriter, r *http.Request) {
	var b contract.LogBatch
	if decode(w, r, &b) {
		ok(w, s.q.AppendLogs(r.Context(), b))
	}
}

func (s *server) sleep(w http.ResponseWriter, r *http.Request) {
	var n contract.SleepNotice
	if decode(w, r, &n) {
		ok(w, s.q.Sleep(r.Context(), n))
	}
}

func (s *server) leave(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Now bool `json:"now"`
	}
	if !decode(w, r, &body) {
		return
	}
	waiting, err := s.q.Leave(r.Context(), r.PathValue("id"), body.Now)
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, map[string]bool{"ok": true, "waiting_for_non_resumable": waiting})
}

func ok(w http.ResponseWriter, err error) {
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, map[string]bool{"ok": true})
}

// ---- operator -----------------------------------------------------------

func (s *server) hostOff(w http.ResponseWriter, r *http.Request) {
	var body contract.HostOff
	if !decode(w, r, &body) {
		return
	}
	id := r.PathValue("id")
	if body.Machine != "" && body.Machine != id {
		fail(w, refusal(http.StatusBadRequest, "host_control_invalid"))
		return
	}
	body.Machine = id
	st, err := s.q.SetHostOff(r.Context(), body)
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, st)
}

func (s *server) hostState(w http.ResponseWriter, r *http.Request) {
	st, err := s.q.HostState(r.Context(), r.PathValue("id"))
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, st)
}

// policyDoc is the operator policy on the wire: its revision and its YAML.
type policyDoc struct {
	Revision uint64 `json:"revision"`
	YAML     string `json:"yaml"`
}

func (s *server) policy(w http.ResponseWriter, r *http.Request) {
	p, doc, err := s.q.Policy(r.Context())
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, policyDoc{Revision: p.Revision, YAML: string(doc)})
}

func (s *server) setPolicy(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ExpectedRevision *uint64 `json:"expected_revision"`
		YAML             string  `json:"yaml"`
	}
	if !decode(w, r, &body) {
		return
	}
	if body.ExpectedRevision == nil {
		fail(w, refusal(http.StatusBadRequest, "policy_invalid"))
		return
	}
	p, err := s.q.SetPolicy(r.Context(), []byte(body.YAML), *body.ExpectedRevision)
	var e *contract.APIError
	if errors.As(err, &e) && e.Code == contract.CodePolicyRevision {
		if current, _, readErr := s.q.Policy(r.Context()); readErr == nil {
			failWith(w, err, map[string]any{"current_revision": current.Revision})
			return
		}
	}
	if err != nil {
		fail(w, err)
		return
	}
	_, doc, err := s.q.Policy(r.Context())
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, policyDoc{Revision: p.Revision, YAML: string(doc)})
}

func (s *server) parity(w http.ResponseWriter, r *http.Request) {
	list, err := s.q.Parity(r.Context())
	if err != nil {
		fail(w, err)
		return
	}
	project := r.URL.Query().Get("project")
	out := []contract.ParityApproval{}
	for _, p := range list {
		if project == "" || p.Project == project {
			out = append(out, p)
		}
	}
	reply(w, out)
}

func (s *server) changeParity(remove bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var p contract.ParityApproval
		if !decode(w, r, &p) {
			return
		}
		if err := s.q.SetParity(r.Context(), p, remove); err != nil {
			fail(w, err)
			return
		}
		s.parity(w, r)
	}
}
