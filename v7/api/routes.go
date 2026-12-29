package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
)

func (s *server) routes() {
	m := s.mux
	m.HandleFunc(contract.RoutePing, s.ping)
	if s.o.FeedbackDir != "" {
		m.HandleFunc(contract.RouteFeedback, s.feedback)
	}
	m.HandleFunc(contract.RouteSubmit, s.submit)
	m.HandleFunc(contract.RouteReplicas, s.submit)
	m.HandleFunc(contract.RouteQueueReplicas, s.submit)
	m.HandleFunc(contract.RouteSubmitNotify, s.submit)
	m.HandleFunc(contract.RouteJob, s.job)
	m.HandleFunc(contract.RouteSubmission, s.submission)
	m.HandleFunc(contract.RouteJobLedger, s.ledger)
	m.HandleFunc(contract.RouteJobLogs, s.logs)
	m.HandleFunc(contract.RouteAttachNotify, s.attachNotify)
	m.HandleFunc(contract.RoutePriority, s.priority)
	m.HandleFunc(contract.RoutePause, s.pause)
	m.HandleFunc(contract.RouteResume, s.resume)
	m.HandleFunc(contract.RouteCancel, s.cancel)
	m.HandleFunc(contract.RouteWithdrawReplica, s.cancel)
	m.HandleFunc(contract.RouteCancelKey, s.cancelKey)
	m.HandleFunc(contract.RouteWait, s.wait)
	m.HandleFunc(contract.RouteStatus, s.status)
	m.HandleFunc(contract.RouteHealth, s.health)
	m.HandleFunc(contract.RouteStatusPage, s.page)
	m.HandleFunc(contract.RouteWatch, s.picture)
	m.HandleFunc(contract.RouteIdleRelease, func(w http.ResponseWriter, r *http.Request) {
		var engines []contract.IdleEngine
		if decode(w, r, &engines) {
			reply(w, s.q.IdleRelease(r.Context(), engines))
		}
	})
	s.advice(contract.RouteResolve, s.o.Resolve)
	s.advice(contract.RoutePortability, s.o.Portability)
	m.HandleFunc(contract.RouteExtensionAdd, s.addExtension)
	m.HandleFunc(contract.RouteExtensionGet, s.extension)
	m.HandleFunc(contract.RouteExtensions, s.extensions)
	m.HandleFunc(contract.RouteReceiver, s.receiver)

	// The file store owns every /api/files/ route.
	m.Handle(filesPrefix, s.blobs)

	m.HandleFunc(contract.RoutePrefetch, s.prefetch)
	m.HandleFunc(contract.RouteCheckin, s.checkin)
	m.HandleFunc(contract.RouteCheckinHint, s.checkinHint)
	m.HandleFunc(contract.RouteComplete, s.complete)
	m.HandleFunc(contract.RoutePipelinePull, s.pipelinePull)
	m.HandleFunc(contract.RoutePipelineSettle, s.pipelineSettle)
	m.HandleFunc(contract.RouteCheckpoint, s.checkpoint)
	m.HandleFunc(contract.RouteLogBatch, s.logBatch)
	m.HandleFunc(contract.RouteSleep, s.sleep)
	m.HandleFunc(contract.RouteLeave, s.leave)
	m.HandleFunc(contract.RouteBody, s.body)
	m.HandleFunc(contract.RouteDonor, s.donor)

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
	if s.o.Attach != nil {
		m.Handle("/api/attach/", s.o.Attach)
	}
	if s.o.Line != nil {
		m.Handle("GET /attach", s.o.Line)
		m.Handle("GET /attach/myce", s.o.Line)
		m.Handle("GET /api/attach/door", s.o.Line)
	}
	if s.o.Standbys != nil {
		m.Handle(contract.RouteSeatAsk, s.o.Standbys)
		m.Handle(contract.RouteSeatReport, s.o.Standbys)
	}
	if s.o.Dev != nil {
		m.Handle("/api/dev/", s.o.Dev)
	}
}

func (s *server) ping(w http.ResponseWriter, r *http.Request) {
	reply(w, map[string]any{"version": 1, "fingerprint": s.o.Fingerprint, "queue_progress": s.prog.read()})
}

// ---- jobs ---------------------------------------------------------------

// validKey decodes a raw submission_key: absent is allowed; anything present
// must be a string of the documented alphabet.
func validKey(raw json.RawMessage) (string, bool) {
	if raw == nil {
		return "", true
	}
	var key string
	if json.Unmarshal(raw, &key) != nil {
		return "", false
	}
	return key, contract.ValidSubmissionKey(key)
}

func (s *server) submit(w http.ResponseWriter, r *http.Request) {
	var body struct {
		contract.Spec
		Key json.RawMessage `json:"submission_key"`
	}
	f, _ := w.(*failure)
	parse := func(data []byte, v any) error {
		err := strictJSON(data, v)
		if err != nil && f != nil && f.submission != nil {
			// A strict decode can stop before the identifiers. Read only
			// those fields from the same JSON value, ignoring job data.
			_ = json.Unmarshal(data, &f.submission.identity)
		}
		return err
	}
	if !decodeWith(w, r, &body, parse, messages[contract.CodeRequestInvalid]) {
		return
	}
	key, ok := validKey(body.Key)
	if f != nil && f.submission != nil {
		f.submission.identity = submissionIdentity{Project: body.Project, Key: key}
	}
	if !ok {
		fail(w, refusal(http.StatusBadRequest, contract.CodeSubmissionInvalid))
		return
	}
	req := contract.SubmitRequest{Spec: body.Spec}
	req.Spec.SubmissionKey = key
	req.Replicas = r.URL.Path == contract.RouteReplicas[len("POST "):]
	req.QueueReplicas = r.URL.Path == contract.RouteQueueReplicas[len("POST "):]
	if r.URL.Path == contract.RouteSubmitNotify[len("POST "):] {
		req.NotifyTarget = r.Header.Get(contract.HeaderCompletionTarget)
		if !contract.ValidReceiverName(req.NotifyTarget) {
			fail(w, refusal(http.StatusBadRequest, "completion_target_invalid"))
			return
		}
	}
	j, err := s.q.Submit(r.Context(), req)
	if err != nil {
		s.failJob(w, err, "")
		return
	}
	reply(w, publicJob(j))
}

// jobReply is every job reply: the job's public projection, with spec.run
// written as {} (spec §3.2).
type jobReply struct {
	contract.Job
	Spec replySpec `json:"spec"`
}

type replySpec struct {
	contract.Spec
	Run struct{} `json:"run"`
}

func publicJob(j contract.Job) jobReply {
	j = j.Public()
	return jobReply{Job: j, Spec: replySpec{Spec: j.Spec}}
}

func (s *server) submission(w http.ResponseWriter, r *http.Request) {
	var lookup contract.SubmissionLookup
	if !decode(w, r, &lookup) {
		return
	}
	if !contract.ValidSubmissionKey(lookup.Key) || lookup.Project == "" || lookup.Fingerprint == "" {
		fail(w, refusal(http.StatusBadRequest, contract.CodeSubmissionInvalid))
		return
	}
	j, err := s.q.SubmissionJob(r.Context(), lookup)
	if err != nil {
		s.failJob(w, err, "")
		return
	}
	reply(w, publicJob(j))
}

func (s *server) job(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	j, err := s.q.Job(r.Context(), id)
	if err != nil {
		s.failJob(w, err, id)
		return
	}
	if r.URL.Query().Get("view") == "wait" && !j.State.Terminal() {
		reason := j.Reason
		if j.Hold != nil {
			reason = j.Hold.Summary() + "; next: " + j.Hold.Next
		}
		reply(w, struct {
			ID         string               `json:"id"`
			State      contract.JobState    `json:"state"`
			Reason     string               `json:"reason,omitempty"`
			Hold       *contract.Hold       `json:"hold,omitempty"`
			PieceHolds []contract.PieceHold `json:"piece_holds,omitempty"`
		}{j.ID, j.State, reason, j.Hold, j.PieceHolds})
		return
	}
	reply(w, publicJob(j))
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
	page, err := s.q.LogPage(r.Context(), id, after, contract.LogPageRows)
	if err != nil {
		s.failJob(w, err, id)
		return
	}
	if r.URL.Query().Get("page") == "1" {
		reply(w, page)
		return
	}
	s.legacyLogs(w, r, id, page)
}

// Older clients stop after any array shorter than 256 rows. Keep that
// framing by streaming bounded pages to the writer, with no read transaction
// open during network I/O.
func (s *server) legacyLogs(w http.ResponseWriter, r *http.Request, id string, page contract.LogPage) {
	w.Header().Set("Content-Type", "application/json")
	count := 0
	for {
		data, err := json.Marshal(page.Chunks)
		if err != nil {
			logReplyFailed(w, err)
			return
		}
		if count > 0 {
			if len(page.Chunks) == 0 {
				data = data[1:] // just close the array
			} else {
				data[0] = ','
			}
		}
		count += len(page.Chunks)
		done := page.Next == 0 || count == contract.LogPageRows
		if done {
			data = append(data, '\n')
		} else {
			data = data[:len(data)-1] // the next write continues the array
		}
		if _, err := w.Write(data); err != nil || done {
			return
		}
		page, err = s.q.LogPage(r.Context(), id, page.Next, contract.LogPageRows-count)
		if err != nil {
			logReplyFailed(w, err)
			return
		}
	}
}

// A streaming reply may already have started. Leave the JSON incomplete so
// clients report a read error instead of treating it as the end of the log.
func logReplyFailed(w http.ResponseWriter, err error) {
	if f, ok := w.(*failure); ok {
		f.cause = err
	}
}

func (s *server) attachNotify(w http.ResponseWriter, r *http.Request) {
	var body contract.AttachNotifyRequest
	if !decode(w, r, &body) {
		return
	}
	if !contract.ValidReceiverName(body.Target) {
		fail(w, refusal(http.StatusBadRequest, "completion_target_invalid"))
		return
	}
	id := r.PathValue("id")
	delivery, err := s.q.AttachNotify(r.Context(), id, body)
	if err != nil {
		s.failJob(w, err, id)
		return
	}
	reply(w, map[string]string{"delivery_id": delivery})
}

func (s *server) priority(w http.ResponseWriter, r *http.Request) {
	var body contract.PriorityRequest
	if !decode(w, r, &body) {
		return
	}
	id := r.PathValue("id")
	j, err := s.q.Reprioritize(r.Context(), id, body)
	s.answerJob(w, j, err, id)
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
	reply(w, publicJob(j))
}

func (s *server) cancel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	query := r.URL.Query()
	var c contract.Cancellation
	var err error
	switch {
	case r.Pattern == contract.RouteWithdrawReplica:
		c, err = s.q.WithdrawReplica(r.Context(), id)
	case query.Has("project"):
		if query.Get("project") == "" {
			fail(w, refusal(http.StatusBadRequest, contract.CodeRequestInvalid))
			return
		}
		c, err = s.q.CancelInProject(r.Context(), id, query.Get("project"))
	default:
		c, err = s.q.Cancel(r.Context(), id)
	}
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

func checkingTools(route string, r *http.Request) bool {
	return route == contract.RouteResolve && r.URL.Query().Get("check_tools") == "1"
}

func (s *server) advice(route string, f contract.AdviceFunc) {
	if f == nil {
		return
	}
	s.mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
		if route == contract.RouteResolve && r.URL.Query().Get("replica_preview") == "1" {
			var request contract.ReplicaPreviewRequest
			if decode(w, r, &request) {
				out, err := s.q.PreviewReplicas(r.Context(), request)
				if err != nil {
					fail(w, err)
					return
				}
				reply(w, out)
			}
			return
		}
		body, ok := readBody(w, r)
		if !ok {
			return
		}
		var changed chan struct{}
		if checkingTools(route, r) {
			// A cold qualification can wait for the next inventory without
			// first creating a pinned job or uploading project files.
			changed = make(chan struct{}, 1)
			defer s.probes.Delete(changed)
		}
		var deadline <-chan time.Time
		var expired bool
		for {
			v, err := s.q.View(r.Context())
			if err != nil {
				fail(w, err)
				return
			}
			if changed != nil {
				v.ToolChecks = make(map[string][]string)
			}
			out, err := f(r.Context(), body, v)
			if err != nil {
				fail(w, err)
				return
			}
			if len(v.ToolChecks) == 0 || expired {
				reply(w, out)
				return
			}
			s.probes.Store(changed, v.ToolChecks)
			if deadline == nil {
				allowance := contract.SilentPeriods * contract.IdlePeriod
				for _, m := range v.Machines {
					if _, waiting := v.ToolChecks[m.ID]; waiting {
						allowance = max(allowance, m.Allowance)
						// Ask once. The worker reports the result when its probe finishes.
						if h := s.o.CheckinHints; h != nil {
							h.WakeCheckin(contract.WorkerSession{Machine: m.ID, Session: m.Session})
						}
					}
				}
				deadline = time.After(allowance)
			}
			select {
			case <-r.Context().Done():
				return
			case <-changed:
			case <-deadline:
				expired = true // one last snapshot, excluding unanswered routes
			}
		}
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

func (s *server) extensions(w http.ResponseWriter, r *http.Request) {
	list, err := s.q.Extensions(r.Context())
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, list)
}

// receiver registers a project's webhook receiver. Only job events contact
// the receiver. Its URL is a secret: never returned or logged.
func (s *server) receiver(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var body contract.Receiver
	if !decode(w, r, &body) {
		return
	}
	project, name := r.PathValue("project"), r.PathValue("name")
	if project == "" || strings.ContainsAny(project, "/\r\n\x00") || !contract.ValidReceiverName(name) || !body.ValidSubscription() || s.dest.check(body.URL) != nil {
		fail(w, refusal(http.StatusBadRequest, "notify_receiver_invalid"))
		return
	}
	if err := s.q.SetReceiver(r.Context(), project, name, body); err != nil {
		fail(w, err)
		return
	}
	reply(w, map[string]string{"project": project, "name": name})
}

// ---- workers ------------------------------------------------------------

func (s *server) checkinHint(w http.ResponseWriter, r *http.Request) {
	var id contract.WorkerSession
	r.Body = http.MaxBytesReader(w, r.Body, contract.ControlBytes)
	if !decodeWorker(w, r, &id) {
		return
	}
	if id.Machine == "" || id.Session == "" {
		fail(w, refusal(http.StatusBadRequest, contract.CodeRequestInvalid))
		return
	}
	if s.o.CheckinHints == nil {
		fail(w, refusal(http.StatusNotFound, "route_unknown"))
		return
	}
	wake, stop := s.o.CheckinHints.WatchCheckin(id)
	defer stop()
	select {
	case <-r.Context().Done():
	case <-wake:
		reply(w, true)
	case <-time.After(contract.CheckinHintWait):
		reply(w, false)
	}
}

func (s *server) prefetch(w http.ResponseWriter, r *http.Request) {
	var req contract.PrefetchRequest
	if !decodeWorker(w, r, &req) {
		return
	}
	inputs, err := s.q.FetchPrefetch(r.Context(), req)
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, inputs)
}

func (s *server) checkin(w http.ResponseWriter, r *http.Request) {
	var c contract.Checkin
	if !decodeWorker(w, r, &c) {
		return
	}
	c.TerminalGeneration = r.Header.Get(contract.TerminalGenerationHeader)
	if session, raw, ok := strings.Cut(r.Header.Get(contract.CheckinDeliveryHeader), "/"); ok && session != "" {
		if number, err := strconv.ParseUint(raw, 10, 64); err == nil {
			c.DeliverySession, c.DeliveryNumber = session, number
		}
	}
	out, err := s.q.Checkin(r.Context(), c)
	if err != nil {
		fail(w, err)
		return
	}
	out.QueueRelease, out.QueueReplaced = s.o.Release, s.o.Replaced != nil && s.o.Replaced()
	s.checkTools(c.Machine, &out)
	reply(w, out)
}

// Hints never displace the committed reply. Only a subsequent queue
// snapshot can establish that a worker has the requested executable.
func (s *server) checkTools(machine string, out *contract.CheckinReply) {
	if out.Binding != nil && out.Binding.Replayed {
		return
	}
	var extra []string
	s.probes.Range(func(key, entry any) bool {
		if names, waiting := entry.(map[string][]string)[machine]; waiting {
			extra = append(extra, names...)
			select {
			case key.(chan struct{}) <- struct{}{}:
			default:
			}
		}
		return true
	})
	if len(extra) == 0 {
		return
	}
	original := out.Tools
	all := append(extra, original...)
	slices.Sort(all)
	out.Tools = slices.Compact(all)
	if !out.FitsControl() {
		out.Tools = original
	}
}

func (s *server) complete(w http.ResponseWriter, r *http.Request) {
	var c contract.AttemptResult
	if decodeWorker(w, r, &c) {
		ok(w, s.q.Complete(r.Context(), c))
	}
}

func (s *server) checkpoint(w http.ResponseWriter, r *http.Request) {
	var p contract.CheckpointPublication
	if !decodeWorker(w, r, &p) {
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
	if decodeWorker(w, r, &b) {
		ok(w, s.q.AppendLogs(r.Context(), b))
	}
}

func (s *server) sleep(w http.ResponseWriter, r *http.Request) {
	var n contract.SleepNotice
	if decodeWorker(w, r, &n) {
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
	if !body.Off && body.Action == "" {
		w.Header().Set(contract.HeaderMaintenanceReleased, strconv.FormatBool(st.MaintenanceReleased))
	}
	reply(w, st)
}

func (s *server) hostState(w http.ResponseWriter, r *http.Request) {
	machine := r.PathValue("id")
	st, err := s.q.HostState(r.Context(), machine)
	if err != nil {
		fail(w, err)
		return
	}
	if r.URL.Query().Get("detail") != "full" {
		reply(w, st)
		return
	}
	history, err := s.q.HostHistory(r.Context(), machine)
	if err != nil {
		fail(w, err)
		return
	}
	// A completion may commit after the current-state read. Keep that
	// attempt in the running snapshot and show its ending on the next read.
	running := make(map[contract.AttemptRef]bool, len(st.Running))
	for _, ref := range st.Running {
		running[ref] = true
	}
	history = slices.DeleteFunc(history, func(a contract.HostAttempt) bool { return running[a.Ref] })
	reply(w, struct {
		contract.HostState
		History []contract.HostAttempt `json:"history"`
	}{HostState: st, History: history})
}

func (s *server) policy(w http.ResponseWriter, r *http.Request) {
	p, doc, err := s.q.Policy(r.Context())
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, contract.PolicyDocument{Revision: p.Revision, YAML: string(doc)})
}

func (s *server) setPolicy(w http.ResponseWriter, r *http.Request) {
	var body contract.PolicyUpdate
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
	// Use this write's document so the revision and YAML stay together
	// even if another writer has already committed a newer revision.
	doc := body.YAML
	if doc == "" {
		doc = contract.DefaultPolicy
	}
	reply(w, contract.PolicyDocument{Revision: p.Revision, YAML: doc, Warning: p.Warning})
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
		if !remove {
			if strings.TrimSpace(p.Evidence) == "" {
				fail(w, &contract.APIError{Status: 400, Code: contract.CodeRequestInvalid, Message: "parity requires an evidence job"})
				return
			}
			job, err := s.q.Job(r.Context(), p.Evidence)
			if err != nil {
				s.failJob(w, err, p.Evidence)
				return
			}
			if err := p.BindEvidence(job); err != nil {
				fail(w, &contract.APIError{Status: 400, Code: contract.CodeRequestInvalid, Message: err.Error()})
				return
			}
		}
		if err := s.q.SetParity(r.Context(), p, remove); err != nil {
			fail(w, err)
			return
		}
		s.parity(w, r)
	}
}
