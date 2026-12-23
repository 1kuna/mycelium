package core

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// Member serves the elected queue. Each request stays in its original
// leadership term through admission, publication and reply projection.
type Member struct {
	memberOwner
	seal            *contract.TerminalSeal
	exec            *executor
	config          Config
	clock           contract.Clock
	cluster         string
	mu              sync.Mutex
	opened          readiness
	contact         *Queue
	renewals        sync.Mutex
	legacyProbes    sync.Map
	legacySlotsOnce sync.Once
	legacySlots     chan struct{}
	fileExpiry      sync.Mutex
	fileReclaimOnce sync.Once
	fileReclaim     chan struct{}
	resumeChecks    map[*resumeCheck]struct{}
	demand          demandReader
	retentionPass   sync.Mutex
	retentionPace   retentionPace
	retentionStatus atomic.Pointer[contract.RecordRetentionHealth]
	planned         time.Time // start of the last successful plan
	planCost        time.Duration
}

// Periodic fallback for changes without an explicit placement signal.
const memberPlanEvery = 5 * time.Second

func OpenMember(ctx context.Context, cfg shared.MemberConfig, data *paged.Store, scratch string, config Config, alerts func(contract.View) []contract.Alert, install orderedInstaller) (*Member, error) {
	if data == nil || alerts == nil || install == nil {
		return nil, shared.ErrInvalidBootstrap
	}
	if err := data.PrepareIndex(ctx); err != nil {
		return nil, err
	}
	e := newCommandExecutor(data, scratch, alerts, install)
	e.retentionSource = cfg.ReplicaID
	owner, err := shared.OpenMember(ctx, cfg, e.program())
	if err != nil {
		return nil, err
	}
	m := &Member{memberOwner: owner, config: config, exec: e, clock: cfg.Clock, cluster: cfg.Cluster}
	m.demand = demandReader{clock: cfg.Clock, data: data, dir: scratch, cluster: cfg.Cluster, barrier: m.transferBarrier}
	// A voter may not read its projection until it joins; it builds the
	// index in the background and walks every row until then.
	go func() {
		if err := e.prime(ctx, cfg.Clock); err != nil && ctx.Err() == nil {
			log.Printf("queue: finished-job index not built: %v", err)
		}
	}()
	return m, nil
}

func (m *Member) read(ctx context.Context, fn func(*paged.View) error) error {
	return m.readFrom(ctx, m.exec.data.ReadControl, fn)
}

func (m *Member) bulkRead(ctx context.Context, fn func(*paged.View) error) error {
	return m.readFrom(ctx, m.exec.data.Read, fn)
}

func (m *Member) readFrom(ctx context.Context, read func(context.Context, func(*paged.View) error) error, fn func(*paged.View) error) error {
	term := m.LeaderTerm()
	root, err := m.Barrier(ctx, term)
	if err != nil {
		return err
	}
	return read(ctx, func(v *paged.View) error {
		if v.Root().Index < root.Index || v.Root().Term != term || m.LeaderTerm() != term {
			return shared.ErrUnavailable
		}
		if err := fn(v); err != nil {
			return err
		}
		if m.LeaderTerm() != term {
			return shared.ErrUnavailable
		}
		return nil
	})
}

func (m *Member) choices(term uint64, arrival int64) (command.Facts, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if term == 0 || term < m.opened.Term || term != m.LeaderTerm() {
		return command.Facts{}, shared.ErrUnavailable
	}
	now := m.clock.Now().UnixNano()
	if term != m.opened.Term {
		m.opened = readiness{term, now}
		m.contact = queueImage(Config{Clock: m.clock})
		m.contact.openedAt = time.Unix(0, now)
	}
	f := command.Facts{Canonicalizer: 1, OpenedAt: m.opened.OpenedAt, Clock: now, Arrival: arrival}
	rand.Read(f.Seed[:])
	return f, nil
}

type pruneReplyKey struct{}

// Decide prepares read-heavy retention work before admission to either writer.
func (m *Member) Decide(ctx context.Context, term uint64, in command.Input, src *io.SectionReader, facts command.Facts, background bool, fence func() error) (shared.Candidate, paged.Root, error) {
	if !m.exec.returned {
		facts.Placement = in.Op.PlacementRevision()
	}
	if in.Op != command.Prune || in.Event.Phase != pruneDetached && in.Event.Phase != pruneObservations {
		if background && (in.Op == command.Prune || in.Op == command.ImportJobHistory) {
			if err := m.retentionPace.wait(ctx); err != nil {
				return shared.Candidate{}, m.exec.data.Current(), err
			}
		}
		return m.memberOwner.Decide(ctx, term, in, src, facts, background, fence)
	}
	if in.Event.Phase == pruneDetached {
		if err := m.exec.ensureRetention(ctx); err != nil {
			return shared.Candidate{}, m.exec.data.Current(), err
		}
	}
	base, err := m.Barrier(ctx, term)
	if err != nil {
		return shared.Candidate{}, base, err
	}
	a := adminCommand{event: in.Event}
	err = a.preparePrune(ctx, m.exec, base)
	if job, ok := a.value.(*jobExpiry); ok {
		if reply, ok := ctx.Value(pruneReplyKey{}).(*pruneResult); ok {
			reply.batch = job
		}
		if err == nil {
			job.logFindings()
		}
	}
	if err != nil {
		return shared.Candidate{}, base, err
	}
	var empty pruneResult
	if empty.emptyScan(a.value) {
		raw, err := json.Marshal(empty)
		return shared.Candidate{Result: raw}, base, err
	}
	if background {
		if err := m.retentionPace.wait(ctx); err != nil {
			return shared.Candidate{}, base, err
		}
	}
	ctx = context.WithValue(ctx, preparedPrune{}, preparedPrune{base, a.value})
	return m.memberOwner.Decide(ctx, term, in, src, facts, background, fence)
}

func (m *Member) request(ctx context.Context, req command.Request, body any, arrival int64, background bool, project func(*paged.View, decisionReceipt, *paged.Root) error) error {
	if !background {
		m.retentionPace.beginRequest()
		defer m.retentionPace.endRequest()
	}
	term := m.LeaderTerm()
	if term == 0 {
		return shared.ErrUnavailable
	}
	if resume, ok := body.(resumeInput); ok && resume.term != term {
		return shared.ErrUnavailable
	}

	if submit, ok := body.(contract.SubmitRequest); ok {
		raw, err := json.Marshal(submit.Spec)
		if err != nil {
			return err
		}
		req.Body, req.Length = bytes.NewReader(raw), int64(len(raw))
	} else if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		req.Body, req.Length = bytes.NewReader(raw), int64(len(raw))
	}
	var generation uint64
	var buf bytes.Buffer
	in, err := command.Capture(&buf, req)
	if err != nil {
		return err
	}
	if req.Op != command.Resume {
		generation, err = m.verify(ctx, req.Op, body)
		if err != nil {
			return err
		}
	}
	start := m.clock.Now()
	facts, err := m.choices(term, arrival)
	if err != nil {
		return err
	}
	facts.Generation = generation
	src := io.NewSectionReader(bytes.NewReader(buf.Bytes()), 0, int64(buf.Len()))
	var reply *paged.ReplyRead
	if project != nil {
		ctx, reply = paged.WithReplyRead(ctx, req.Op == command.Checkin || req.Op == command.Complete)
		defer reply.Close()
	}
	candidate, root, err := m.Decide(ctx, term, in, src, facts, background, nil)
	if report, checkin := body.(contract.Checkin); checkin || req.Op == command.Complete || req.Op == command.Submit || req.Op == command.SubmitNotify {
		stats := m.exec.data.Stats()
		d := candidate.Timing
		log.Printf("queue decision op=%d term=%d index=%d round=%d retry=%t duplicate=%t failed=%t elapsed=%s wait=%s prepare=%s agreement=%s apply=%s sync=%s concurrent_cleanup=%s live_bytes=%d allocated_bytes=%d reusable_bytes=%d pinned_bytes=%d readers=%d", req.Op, term, root.Index, report.Round, report.Retry, candidate.Duplicate, err != nil, m.clock.Now().Sub(start), d.Wait, d.Prepare, d.Agreement, d.Apply, d.Sync, d.Cleanup, root.Bytes, stats.AllocatedBytes, stats.ReusableBytes, stats.PinnedBytes, stats.Readers)
	}
	if err != nil || project == nil {
		return err
	}
	return reply.Read(ctx, func(v *paged.View) error {
		if m.LeaderTerm() != term || v.Root() != root {
			return shared.ErrUnavailable
		}
		var receipt decisionReceipt
		if candidate.Duplicate {
			if err := json.Unmarshal(candidate.Result, &receipt); err != nil {
				return err
			}
			return project(v, receipt, nil)
		}
		if err := readWorkerJSON(v, candidate.Receipt, &receipt); err != nil {
			return err
		}
		if receipt.Sequence != root.Sequence {
			return paged.ErrCorrupt
		}
		return project(v, receipt, &root)
	})
}

func (m *Member) Setting(ctx context.Context, key string) ([]byte, error) {
	var value json.RawMessage
	err := m.read(ctx, func(v *paged.View) error {
		_, err := pagedRow(v, store.Settings, key, &value)
		return err
	})
	return value, err
}

func (m *Member) SetSetting(ctx context.Context, key string, value []byte) error {
	req := command.Request{Op: command.SetSetting, First: key, Body: bytes.NewReader(value), Length: int64(len(value))}
	return m.request(ctx, req, nil, 0, false, nil)
}

func (m *Member) WatchCheckin(id contract.WorkerSession) (<-chan struct{}, func()) {
	return m.exec.WatchCheckin(id)
}

func (m *Member) WakeCheckin(id contract.WorkerSession) { m.exec.WakeCheckin(id) }

func (m *Member) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	if m.seal != nil && c.TerminalGeneration != m.seal.Generation {
		return contract.CheckinReply{Seal: m.seal}, nil
	}
	if m.seal == nil && c.TerminalGeneration != "" {
		return contract.CheckinReply{}, shared.ErrUnavailable
	}
	m.mu.Lock()
	contact := m.contact
	m.mu.Unlock()
	arrival := m.clock.Now().UnixNano()
	if contact != nil {
		arrival = contact.noteRound(c).UnixNano()
	}
	var reply contract.CheckinReply
	err := m.request(ctx, command.Request{Op: command.Checkin}, c, arrival, false, func(v *paged.View, r decisionReceipt, committed *paged.Root) error {
		if r.Round == nil || r.Round.Machine != c.Machine || r.Round.Session != c.Session || r.Round.Ledger != c.Ledger || r.Round.Round != c.Round {
			return command.ErrConflict
		}
		var err error
		binding := contract.CheckinBinding{Cluster: m.cluster, Term: v.Root().Term}
		if m.seal != nil {
			binding.Generation = m.seal.Generation
		}
		reply, err = r.checkinReply(v, binding, committed)
		return err
	})
	return reply, err
}

func (m *Member) AppendLogs(ctx context.Context, b contract.LogBatch) error {
	if len(b.Chunks) == 0 {
		return nil
	}
	return m.request(ctx, command.Request{Op: command.AppendLogs}, b, 0, true, nil)
}

func (m *Member) Receiver(ctx context.Context, project, name string) (contract.Receiver, error) {
	var receiver contract.Receiver
	err := m.read(ctx, func(v *paged.View) error {
		found, err := pagedRow(v, store.Receivers, project+"/"+name, &receiver)
		if err == nil && !found {
			return apiErr(404, "receiver_unknown", "no webhook receiver "+name+" is registered for project "+project)
		}
		return err
	})
	return receiver, err
}

func (m *Member) SetReceiver(ctx context.Context, project, name string, r contract.Receiver) error {
	return m.request(ctx, command.Request{Op: command.SetReceiver, First: project, Second: name}, r, 0, false, nil)
}

func (m *Member) Policy(ctx context.Context) (contract.Policy, []byte, error) {
	var doc store.PolicyDoc
	err := m.read(ctx, func(v *paged.View) error {
		_, err := pagedRow(v, store.Policies, "policy", &doc)
		return err
	})
	if err != nil {
		return contract.Policy{}, nil, err
	}
	if doc.YAML == "" {
		doc.YAML = DefaultPolicy
	}
	raw := []byte(doc.YAML)
	p, err := parsePolicy(raw)
	p.Revision = doc.Revision
	return p, raw, err
}

func (m *Member) SetPolicy(ctx context.Context, yaml []byte, revision uint64) (contract.Policy, error) {
	policy, err := parsePolicy(yaml)
	if err != nil {
		return contract.Policy{}, err
	}
	err = m.request(ctx, command.Request{Op: command.SetPolicy}, contract.PolicyUpdate{ExpectedRevision: &revision, YAML: string(yaml)}, 0, false, nil)
	if errors.Is(err, command.ErrConflict) {
		return contract.Policy{}, apiErr(409, contract.CodePolicyRevision, "policy revision changed")
	}
	if err != nil {
		return contract.Policy{}, err
	}
	policy.Revision = revision + 1
	return policy, nil
}

func receiptValue(dst any) func(*paged.View, decisionReceipt, *paged.Root) error {
	return func(_ *paged.View, r decisionReceipt, _ *paged.Root) error {
		return json.Unmarshal(r.Result, dst)
	}
}

func (m *Member) Sleep(ctx context.Context, notice contract.SleepNotice) error {
	return m.request(ctx, command.Request{Op: command.Sleep}, notice, 0, false, nil)
}

func (m *Member) Leave(ctx context.Context, machine string, now bool) (bool, error) {
	var waiting bool
	err := m.request(ctx, command.Request{Op: command.Leave, First: machine}, leaveRequest{Now: now}, 0, false, receiptValue(&waiting))
	return waiting, err
}

func (m *Member) SetHostOff(ctx context.Context, r contract.HostOff) (contract.HostState, error) {
	var state contract.HostState
	err := m.request(ctx, command.Request{Op: command.SetHostOff, First: r.Machine}, r, 0, false, receiptValue(&state))
	return state, err
}

func (m *Member) HostState(ctx context.Context, id string) (contract.HostState, error) {
	var state contract.HostState
	err := m.read(ctx, func(v *paged.View) error {
		q := queueImage(Config{Clock: m.clock})
		var host machine
		found, err := readWorkerRow(v, store.Machines, id, &host.rec)
		if err != nil {
			return err
		}
		if found {
			if err := host.restoreSample(v, v.Root().Term, false); err != nil {
				return err
			}
			q.machines[id] = &host
			p := planExecution{grants: map[string]store.PagedAttempt{}}
			if err := p.readGrants(v, q); err != nil {
				return err
			}
		}
		state, err = q.readHostState(id)
		return err
	})
	return state, err
}

func (m *Member) SetParity(ctx context.Context, p contract.ParityApproval, remove bool) error {
	op := command.SetParity
	if remove {
		op = command.RemoveParity
	}
	return m.request(ctx, command.Request{Op: op}, p, 0, false, nil)
}

func (m *Member) Parity(ctx context.Context) ([]contract.ParityApproval, error) {
	out := []contract.ParityApproval{}
	err := m.read(ctx, func(v *paged.View) error {
		var err error
		out, err = readApprovals(v)
		return err
	})
	return out, err
}

func readApprovals(v *paged.View) ([]contract.ParityApproval, error) {
	out := []contract.ParityApproval{}
	for after := (paged.Key{}); ; {
		row, more, err := store.NextRow(v, store.Parity, after)
		if err != nil || !more {
			return out, err
		}
		var p contract.ParityApproval
		if err := readWorkerJSON(v, store.Column(store.Parity, row, "data"), &p); err != nil {
			return nil, err
		}
		out = append(out, p)
		after = store.AfterRow(store.Parity, row)
	}
}

var _ contract.WorkerAPI = (*Member)(nil)

var errFileAbsent = errors.New("file absent")

// Capture retention state before touching the blob store. The serialized
// writer checks the token again when it names each verified object.
func (m *Member) verify(ctx context.Context, op command.Op, body any) (uint64, error) {
	var files contract.FileManifest
	var field string
	switch op {
	case command.Submit, command.SubmitNotify, command.Replicas, command.QueueReplicas:
		return m.verifySubmission(ctx, body.(contract.SubmitRequest))
	case command.PipelineSettle:
		return m.verifyPipelineSettlement(ctx, body.(contract.PipelineSettlement))
	case command.Complete:
		files, field = resultFiles(body.(contract.AttemptResult)), "outputs"
	case command.PublishCheckpoint:
		files, field = checkpointFiles(body.(contract.CheckpointPublication)), "checkpoint"
	case command.FileReused:
		ref := body.(contract.FileRef)
		var token uint64
		err := m.read(ctx, func(v *paged.View) error {
			var err error
			token, err = reuseGeneration(v, ref.SHA256)
			return err
		})
		if err != nil {
			return 0, err
		}
		if m.config.Blobs == nil {
			return 0, errFileAbsent
		}
		found, err := m.config.Blobs.Stat(ctx, ref)
		if err == nil && !found {
			return 0, errFileAbsent
		}
		return token, err
	default:
		return 0, nil
	}
	// Bind the new outputs or checkpoint to the read position used for
	// verification. Earlier manifests transfer through durable retention cursors.
	var seq uint64
	read := m.exec.data.ReadControl
	if op == command.Complete {
		read = m.exec.data.ReadWorker
	}
	if err := m.readFrom(ctx, read, func(v *paged.View) error {
		seq = v.Root().Sequence
		// The executor still checks the semantic digest and attempt fence.
		// An acknowledged retry can arrive after its files have expired.
		switch r := body.(type) {
		case contract.AttemptResult:
			id := completePrefix + store.AttemptID(r.Ref)
			prior, err := workerPrior(v, workerKey(workerReceipt, id), []byte(id), nil, m.clock.Now())
			if err != nil {
				return err
			}
			if prior.Sequence != 0 {
				files = nil
			}
		case contract.CheckpointPublication:
			j, err := loadControl(v, r.Ref.Job)
			if errors.Is(err, paged.ErrMissing) {
				return contract.ErrStale
			}
			if err != nil {
				return err
			}
			if j.Checkpoint != nil && r.Checkpoint.Generation <= j.Checkpoint.Generation {
				files = nil
			}
		}
		return nil
	}); err != nil {
		return 0, err
	}
	return seq, statAll(ctx, m.config.Blobs, field, true, files)
}

func (m *Member) FileStored(ctx context.Context, ref contract.FileRef) error {
	return m.request(ctx, command.Request{Op: command.FileStored}, ref, 0, false, nil)
}

func (m *Member) FileReused(ctx context.Context, ref contract.FileRef) (bool, error) {
	err := m.request(ctx, command.Request{Op: command.FileReused}, ref, 0, false, nil)
	if errors.Is(err, errFileAbsent) {
		return false, nil
	}
	if errors.Is(err, command.ErrConflict) {
		return false, reupload("file")
	}
	return err == nil, err
}

func publicationResult(dst any) func(*paged.View, decisionReceipt, *paged.Root) error {
	return func(_ *paged.View, r decisionReceipt, _ *paged.Root) error {
		if string(r.Result) == `"stale"` {
			return contract.ErrStale
		}
		if dst == nil {
			return nil
		}
		return json.Unmarshal(r.Result, dst)
	}
}

func (m *Member) Complete(ctx context.Context, r contract.AttemptResult) error {
	err := m.request(ctx, command.Request{Op: command.Complete}, r, 0, false, publicationResult(nil))
	if err != nil && ctx.Err() == nil {
		log.Printf("queue: completion of %s/%d from %s refused: %v", r.Ref.Job, r.Ref.Attempt, r.Machine, err)
	}
	return err
}

func (m *Member) PublishCheckpoint(ctx context.Context, p contract.CheckpointPublication) (contract.CheckpointAck, error) {
	var reply contract.CheckpointAck
	err := m.request(ctx, command.Request{Op: command.PublishCheckpoint}, p, 0, false, publicationResult(&reply))
	return reply, err
}
