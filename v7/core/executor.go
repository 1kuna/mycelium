package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// An executor has no queue, Raft owner, clock, random source or I/O hooks.
type executor struct {
	checkinHints
	data            *paged.Store
	scratch         string
	retentionSource store.ReplicaID

	importedRecipes atomic.Pointer[map[contract.AttemptRef]observationRecipes]
	returned        bool
	places          contract.Planner // the returned member's; nil keeps the replicated planner
	watch           func(contract.Snapshot, contract.Plan, []contract.Observation)
	startupEdits    map[paged.Key]bool // held by the returned member's writer
	observations    atomic.Pointer[observationPrefix]
	finished        finishedJobs
	waitPlan        waitPlanCache
	deliveries      deliveryIndex
	statusPeaks     statusPeakIndex
	runs            indexedRows[contract.Observation] // finished runs, for stalls
	extensions      extensionRows
	live            liveJobs
	retention       retentionImage
	health          *paged.KeySelection
	alerts          func(contract.View) []contract.Alert
	install         orderedInstaller
}

type orderedInstaller func(command.Op, []byte, command.Facts, func(string, any) (bool, error)) (string, any, json.RawMessage, error)

func newCommandExecutor(data *paged.Store, scratch string, alerts func(contract.View) []contract.Alert, install orderedInstaller) *executor {
	return &executor{data: data, scratch: scratch, health: newHealthSelection(), alerts: alerts, install: install}
}

type execution struct {
	owner     *executor
	input     command.Input
	binding   paged.Binding
	seal      paged.Seal
	facts     command.Facts
	request   *adminCommand
	receipt   decisionReceipt
	key       paged.Key
	replaying bool
}

type decisionReceipt struct {
	command.Receipt
	ID     []byte
	Result json.RawMessage
	Demand *contract.DemandVersion `json:",omitempty"`
	Round  *roundFence             `json:",omitempty"`
}

const (
	receiptProject = ^uint64(0)
	receiptBody    = receiptProject - 1
	receiptJob     = receiptProject - 2
)

var readinessKey = paged.Key{Space: paged.Configuration, Owner: 1}
var decisionClock = paged.Key{Space: paged.Configuration, Owner: 2}

func receiptKey(in command.Input, id []byte, seq uint64) paged.Key {
	if in.Epoch == 0 {
		return paged.Key{Space: paged.Receipt, Seq: seq}
	}
	d := sha256.Sum256(id)
	return paged.Key{Space: paged.Receipt, Owner: in.Epoch, Seq: binary.BigEndian.Uint64(d[:8]), Ordinal: binary.BigEndian.Uint64(d[8:16])}
}

func readJSON(v *paged.View, k paged.Key, out any) error {
	var data bytes.Buffer
	if err := v.Copy(k, &data); err != nil {
		return err
	}
	return json.Unmarshal(data.Bytes(), out)
}

func putJSON(b *paged.Batch, k paged.Key, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return b.Put(k, 0, int64(len(data)), bytes.NewReader(data))
}

// The verified request is private to this run. Reopening after interruption
// requires the same verified command from the pinned spool. The transport
// digest covers even trailing JSON padding omitted from decoder scratch.
func (e *executor) begin(ctx context.Context, in command.Input, src io.Reader, f command.Facts, replay bool) (*execution, *decisionReceipt, error) {
	return e.beginPrepared(ctx, in, src, f, replay, nil)
}

func (e *executor) beginPrepared(ctx context.Context, in command.Input, src io.Reader, f command.Facts, replay bool, prune any) (*execution, *decisionReceipt, error) {
	base := e.data.Current()
	if f.Verdict != 1 || f.Term == 0 || f.Term < base.Term ||
		f.BaseRoot != base.Digest || f.BaseIndex != base.Index || f.BaseTerm != base.Term ||
		f.Sequence != base.Sequence || f.Index != base.Index+1 || replay && f.Steps == 0 {
		return nil, nil, command.ErrFormat
	}
	if err := e.data.PrepareIndex(ctx); err != nil {
		return nil, nil, err
	}
	// A timer decision can enter the custody cascade, which needs the
	// finished-job index at this exact base. Placement with a control
	// image has its own live rows and never enters that cascade.
	if e.planner() == nil || in.Op != command.Plan {
		if err := e.data.ReadDecision(ctx, func(v *paged.View) error {
			if v.Root() != base {
				return nil
			}
			return e.finished.advanceBuilt(v)
		}); err != nil {
			return nil, nil, err
		}
	}
	data := &adminInput{in: in}
	var body *io.SectionReader
	if streamedBody(in.Op) {
		spool, ok := src.(io.ReaderAt)
		if !ok {
			return nil, nil, command.ErrFormat
		}
		var err error
		body, err = in.Field(spool, command.Body)
		if err != nil {
			return nil, nil, err
		}
	}
	if err := in.Encode(io.Discard, io.TeeReader(src, data), f); err != nil {
		return nil, nil, err
	}
	id := data.retryID()
	key := receiptKey(in, id, base.Sequence+1)
	var prior decisionReceipt
	var round *roundFence
	if in.Op == command.Checkin || in.Op == command.Complete {
		if in.Epoch != 0 {
			return nil, nil, command.ErrFormat
		}
		var err error
		id, round, err = workerSelector(in.Op, data.raw)
		if err != nil {
			return nil, nil, err
		}
		key = workerKey(workerReceipt, string(id))
		err = e.data.Ingress(func() error {
			return e.data.InputStep(ctx, base, func(v *paged.View) error {
				var err error
				prior, err = workerPrior(v, key, id, round, time.Unix(0, f.Clock))
				return err
			})
		})
		if err != nil {
			return nil, nil, err
		}
	} else if in.Epoch != 0 {
		err := e.data.ReadDecision(ctx, func(v *paged.View) error {
			if v.Root() != base {
				return paged.ErrBase
			}
			state, err := readEpochState(v)
			if err != nil {
				return err
			}
			if in.Epoch <= state.Retired {
				return command.ErrEpoch
			}
			var epoch command.Epoch
			if err := readJSON(v, paged.Key{Space: paged.Fence, Owner: in.Epoch}, &epoch); err != nil {
				if errors.Is(err, paged.ErrMissing) {
					return command.ErrEpoch
				}
				return err
			}
			if epoch.Number != in.Epoch || epoch.RetryThrough < f.Clock {
				return command.ErrEpoch
			}
			if err := readWorkerJSON(v, key, &prior); err != nil && !errors.Is(err, paged.ErrMissing) {
				return err
			}
			return nil
		})
		if err != nil {
			return nil, nil, err
		}
	}
	version := f.Canonicalizer
	if prior.Sequence != 0 {
		if replay || !bytes.Equal(prior.ID, id) {
			return nil, nil, command.ErrConflict
		}
		version = prior.Canonicalizer
	}
	if version != 1 {
		return nil, nil, command.ErrFormat
	}
	var a *adminCommand
	err := e.data.Ingress(func() error {
		var err error
		a, err = decodeAdmin(ctx, in, data.raw, body)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	a.finished, a.base = &e.finished, base.Index
	a.returned, a.places = e.returned, e.places
	if recipes := e.importedRecipes.Load(); recipes != nil {
		a.importedRecipes = *recipes
	}
	a.importedRecipesPending = e.returned && a.importedRecipes == nil
	if control := e.planner(); control != nil && control.index == base.Index && control.term == f.Term {
		a.control = control
	}
	keep := false
	defer func() {
		if !keep {
			a.close()
		}
	}()
	if prior.Sequence != 0 {
		if prior.Semantic != a.semantic {
			return nil, nil, command.ErrConflict
		}
		return nil, &prior, nil
	}
	if replay && f.Semantic != a.semantic {
		return nil, nil, command.ErrIntegrity
	}
	if input, ok := a.value.(*submissionInput); ok {
		if err := e.data.ReadDecision(ctx, func(v *paged.View) error {
			if v.Root() != base {
				return paged.ErrBase
			}
			if input.submitted.Pipeline != nil && e.returned {
				return e.preparePipelineSubmission(v, a, input, f)
			}
			return input.bindRegistration(v, &e.extensions)
		}); err != nil {
			return nil, nil, err
		}
	}
	switch a.op {
	case command.SetRelease, command.Invite, command.Redeem, command.ReconcileRelease:
		if e.install == nil {
			return nil, nil, command.ErrFormat
		}
		if err := e.data.ReadDecision(ctx, func(v *paged.View) error {
			if v.Root() != base {
				return paged.ErrBase
			}
			a.key, a.value, a.result, err = e.install(a.op, a.value.(json.RawMessage), f, func(key string, dst any) (bool, error) {
				return pagedRow(v, store.Settings, key, dst)
			})
			return err
		}); err != nil {
			return nil, nil, err
		}
	}
	if a.op == command.ImportJobHistory {
		if err := a.value.(retentionImport).bind(e.retentionSource, f.Sequence); err != nil {
			return nil, nil, err
		}
	}
	if a.op == command.Prune {
		if prune != nil {
			a.value = prune
		} else if err := a.preparePrune(ctx, e, base); err != nil {
			return nil, nil, err
		}
	}
	if a.op == command.PipelinePull || a.op == command.PipelineSettle {
		if !e.returned {
			return nil, nil, command.ErrFormat
		}
		if err := e.data.ReadDecision(ctx, func(v *paged.View) error {
			if v.Root() != base {
				return paged.ErrBase
			}
			return e.preparePipelineControl(v, a, f)
		}); err != nil {
			return nil, nil, err
		}
	} else if a.workerCommand() && a.op != command.Tick {
		err := e.data.Ingress(func() error { return a.bindCustody(ctx, e.data, base, f) })
		if err != nil {
			return nil, nil, err
		}
	}
	if resume, ok := a.value.(resumeInput); ok && resume.JobDigest != [32]byte{} {
		if err := e.data.ReadDecision(ctx, func(v *paged.View) error {
			if v.Root() != base {
				return paged.ErrBase
			}
			return resume.check(v, a.key)
		}); err != nil {
			return nil, nil, err
		}
	}
	if expiry, ok := a.value.(fileExpiry); ok {
		if err := e.data.ReadDecision(ctx, func(v *paged.View) error {
			if v.Root() != base {
				return paged.ErrBase
			}
			return expiry.check(v)
		}); err != nil {
			return nil, nil, err
		}
	}
	if in.Op == command.Tick || in.Op == command.Plan || in.Op == command.Replicas || in.Op == command.HealthPass {
		if err := e.data.ReadDecision(ctx, func(v *paged.View) error {
			if v.Root() != base {
				return paged.ErrBase
			}
			return e.preparePlan(v, a, f)
		}); err != nil {
			return nil, nil, err
		}
	}
	f.Semantic = a.semantic
	choices := f
	choices.Steps, choices.ResultRoot, choices.Effects = 0, [32]byte{}, [32]byte{}
	if !replay && choices != f {
		return nil, nil, command.ErrFormat
	}
	next := paged.Position{Index: f.Index, Term: f.Term, Sequence: base.Sequence + 1}
	binding := paged.Binding{Base: base, Next: next, Command: in.ExecutionID(choices)}
	receipt := decisionReceipt{Receipt: command.Receipt{Canonicalizer: version, Semantic: a.semantic, Sequence: next.Sequence}, ID: id, Round: round}
	keep = true
	return &execution{owner: e, input: in, binding: binding, facts: f, request: a, receipt: receipt, key: key, replaying: replay}, nil, nil
}

type readiness struct {
	Term     uint64
	OpenedAt int64
}

func (x *execution) run(b *paged.Batch, c *paged.Cursor) (bool, error) {
	if c.Phase == 0 {
		want := readiness{x.facts.Term, x.facts.OpenedAt}
		var old readiness
		err := readJSON(b.View(), readinessKey, &old)
		if err != nil && !errors.Is(err, paged.ErrMissing) {
			return false, err
		}
		if old.Term > want.Term || old.Term == want.Term && old != want {
			return false, paged.ErrBase
		}
		c.Phase = 1
		if err := putJSON(b, decisionClock, x.facts.Clock); err != nil {
			return false, err
		}
		if old != want {
			return false, putJSON(b, readinessKey, want)
		}
		return false, nil
	}
	if c.Phase == receiptBody || c.Phase == receiptJob {
		envelope := x.receipt
		if envelope.Round != nil {
			version, err := demandVersion(b.View(), x.binding.Base.Cluster)
			if err != nil {
				return false, err
			}
			envelope.Demand = &version
		}
		envelope.Result = x.request.result
		if c.Phase == receiptJob {
			if err := readJSON(b.View(), progressKey, &envelope.Result); err != nil {
				return false, err
			}
		}
		raw, err := json.Marshal(envelope)
		if err != nil {
			return false, err
		}
		done, err := b.Compose(c, x.key, paged.Part{Text: string(raw)})
		if err != nil || !done {
			return false, err
		}
		if c.Phase == receiptJob {
			return true, b.Delete(progressKey)
		}
		return true, nil
	}
	if c.Phase == receiptProject {
		// Cancellation echoes the original project. Splice its quoted
		// value into the receipt without ever loading it in a step.
		envelope := x.receipt
		if err := readJSON(b.View(), progressKey, &envelope.Result); err != nil {
			return false, err
		}
		raw, err := json.Marshal(envelope)
		if err != nil {
			return false, err
		}
		field := []byte(`"project":`)
		pos := bytes.Index(raw, field)
		if pos < 0 {
			return false, paged.ErrCorrupt
		}
		pos += len(field)
		done, err := b.Compose(c, x.key, paged.Part{Text: string(raw[:pos])}, paged.Part{Key: c.After}, paged.Part{Text: string(raw[pos+2:])})
		if !done || err != nil {
			return false, err
		}
		return true, b.Delete(progressKey)
	}
	done, err := store.EditPaged(b, x.binding.Next.Sequence, x.facts.Clock, c, func(t *store.PagedTx) (bool, error) {
		x.request.largeID = len(x.receipt.ID) > paged.PageSize/4
		return x.request.apply(b.View(), t, c, x.facts)
	})
	if err != nil || !done {
		return false, err
	}
	if c.Phase == receiptProject || c.Phase == receiptJob {
		return false, nil
	}
	if x.receipt.Round != nil {
		version, err := demandVersion(b.View(), x.binding.Base.Cluster)
		if err != nil {
			return false, err
		}
		x.receipt.Demand = &version
	}
	if x.largeReceipt() {
		c.Phase = receiptBody
		return false, nil
	}
	x.receipt.Result = x.request.result
	if x.receipt.Result == nil {
		x.receipt.Result = json.RawMessage("null")
	}
	// Outcomes deduplicate against their obligation. Pruning is driven
	// by the retirement watermark and must not create a new receipt.
	switch x.input.Op {
	case command.FinishFileSweep, command.HealthResult, command.PruneReceipts:
		return true, nil
	}
	return true, putJSON(b, x.key, x.receipt)
}

// Reserve for the base64 retry identity and JSON envelope before
// adding a receipt to a logical write.
func (x *execution) largeReceipt() bool {
	return len(x.receipt.ID) > paged.PageSize/4 || len(x.request.result) > paged.PageSize/4
}

// A returned descriptor is a candidate only. Replay requires an exact
// result match, including the step count, even on a durable seal hit.
func (x *execution) checkpoint(s paged.Seal, done bool, err error) (command.Facts, bool, error) {
	if done || err != nil && !errors.Is(err, paged.ErrBusy) {
		x.request.close()
	}
	if err != nil || !done {
		return command.Facts{}, false, err
	}
	got := x.facts
	got.Effects, got.ResultRoot, got.Steps = s.Effects, s.Root.Digest, s.Steps
	if x.replaying && got != x.facts {
		return command.Facts{}, false, command.ErrIntegrity
	}
	x.seal = s
	return got, true, nil
}

func (x *execution) commit(ctx context.Context, input command.Input, committed command.Facts) error {
	if x.seal.Steps == 0 {
		return command.ErrFormat
	}
	want := x.facts
	want.Effects, want.ResultRoot, want.Steps = x.seal.Effects, x.seal.Root.Digest, x.seal.Steps
	if input != x.input || want != committed {
		return command.ErrIntegrity
	}
	var next *plannerState
	var updateRetention func()
	var changed []paged.Key
	control := x.owner.planner()
	if control != nil && control.term != x.facts.Term {
		control = nil
	}
	opening := x.owner.startupEdits != nil
	retention, building := x.owner.retention.beginPublication()
	published := false
	defer func() { x.owner.retention.endPublication(changed, x.seal.Root, updateRetention, published) }()
	expiry := x.request.op == command.Prune && x.request.event.Phase == pruneDetached
	// Expiry cannot change the planning image's live jobs or attempts.
	// Terminal membership belongs to the retention image and is removed
	// by the fence, before the first physical cleanup edit.
	if expiry && control != nil {
		same := *control
		same.index, same.ordered = x.seal.Root.Index, nil
		next = &same
	}
	var match func(paged.Key) bool
	var prepare func(*paged.View, []paged.Key) error
	detach, _ := x.request.value.(*jobExpiry)
	fence := expiry && len(detach.family) != 0
	if opening || building || fence && retention != nil || !expiry && (control != nil || retention != nil) {
		match = controlChange
		if !opening && (expiry || control == nil) {
			match = retentionChange
		}
		prepare = func(v *paged.View, keys []paged.Key) error {
			if building || opening {
				changed = keys
			}
			var err error
			if !expiry && control != nil {
				next, err = control.advance(v, keys, x.facts.Term, false, x.request)
				if err != nil {
					return err
				}
			}
			if retention != nil && (!expiry || fence) {
				updateRetention, err = retention.changes(v, keys)
			}
			return err
		}
	}
	if err := x.owner.data.PublishWithChanges(ctx, x.binding, x.seal, match, prepare, func() any { return next }); err != nil {
		return err
	}
	if fence {
		x.owner.finished.detach(detach.family, detach.root.ID)
	}
	if opening {
		for _, key := range changed {
			x.owner.startupEdits[key] = true
		}
	}
	published = true
	if p := x.request.planning; p != nil && p.refusal == nil {
		x.owner.wake(p.hints)
	}
	if next != nil {
		x.owner.wake(next.ordered)
	}

	if fold, ok := x.request.value.(*observationFold); ok && next == nil {
		x.owner.foldObservationPrefix(x.binding, fold.rows)
	}

	return nil
}
