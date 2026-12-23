package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/launch"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

const (
	workerReceipt = iota + 1
	workerSample
	workerReply
	workerLog
	workerLaunch
	workerEvidence
	workerDetails
	workerPlan
	workerStaging
)

func workerKey(index uint64, id string) paged.Key {
	digest := sha256.Sum256([]byte(id))
	return paged.Key{Space: paged.Worker, Owner: index, Seq: binary.BigEndian.Uint64(digest[:8]), Ordinal: binary.BigEndian.Uint64(digest[8:16])}
}

// Only this envelope is stable across upgrades. Inspect it before selecting
// the decoder for the nested inventory, attempts and capacity readings.
type roundFence struct {
	Machine         string `json:"machine"`
	Session         string `json:"session"`
	PreviousSession string `json:"previous_session,omitempty"`
	Ledger          string `json:"ledger"`
	Round           uint64 `json:"round"`
}

// A worker freezes one body per round and retries it byte for byte, so
// the round names the request. Its body decodes differently in each
// release; the fence does not.
func (r roundFence) semantic() [32]byte {
	data, _ := json.Marshal([]any{r.Machine, r.Session, r.Ledger, r.Round})
	return sha256.Sum256(append([]byte("checkin/"), data...))
}

func workerSelector(op command.Op, body []byte) ([]byte, *roundFence, error) {
	if op == command.Complete {
		var result struct {
			Ref contract.AttemptRef `json:"ref"`
		}
		if err := json.Unmarshal(body, &result); err != nil || result.Ref.Job == "" || result.Ref.Attempt <= 0 {
			return nil, nil, command.ErrFormat
		}
		return []byte(completePrefix + store.AttemptID(result.Ref)), nil, nil
	}
	var r roundFence
	if err := json.Unmarshal(body, &r); err != nil || r.Machine == "" || r.Session == "" || r.Ledger == "" || r.Round == 0 {
		return nil, nil, command.ErrFormat
	}
	return []byte(checkinPrefix + r.Machine), &r, nil
}

func workerPrior(v *paged.View, key paged.Key, id []byte, next *roundFence, now time.Time) (decisionReceipt, error) {
	var receipt decisionReceipt
	err := readWorkerJSON(v, key, &receipt)
	if errors.Is(err, paged.ErrMissing) {
		// Imported receipts predate independent canonicalizer versions.
		var legacy store.Receipt
		found, err := readWorkerRow(v, "receipts", string(id), &legacy)
		if err != nil || !found {
			return decisionReceipt{}, err
		}
		receipt = decisionReceipt{ID: []byte(legacy.ID), Receipt: command.Receipt{Sequence: legacy.Seq, Canonicalizer: 1, Semantic: legacy.Digest}}
		if next != nil {
			var saved checkinReceipt
			if err := json.Unmarshal(legacy.Outcome, &saved); err != nil {
				return decisionReceipt{}, err
			}
			receipt.Round = &roundFence{Machine: next.Machine, Session: legacy.Session, Ledger: saved.Ledger, Round: legacy.Round}
			saved.Retired = nil
			receipt.Result, _ = json.Marshal(saved)
		} else if len(legacy.Outcome) == 0 {
			receipt.Result = json.RawMessage("null")
		} else {
			receipt.Result, _ = json.Marshal(string(legacy.Outcome))
		}
	} else if err != nil {
		return decisionReceipt{}, err
	}
	if !bytes.Equal(receipt.ID, id) || receipt.Sequence == 0 || (next == nil) != (receipt.Round == nil) {
		return decisionReceipt{}, paged.ErrCorrupt
	}
	if next == nil {
		// Detachment retires the completion with its job, even while a
		// later cleanup decision still owns the physical receipt.
		attempt := strings.TrimPrefix(string(id), completePrefix)
		end := strings.LastIndexByte(attempt, '/')
		if end <= 0 {
			return decisionReceipt{}, paged.ErrCorrupt
		}
		if _, err := store.PagedData(v, store.Jobs, attempt[:end]); errors.Is(err, paged.ErrMissing) {
			// An attempt undergoing detached cleanup still has its control
			// record until its completion receipt has been removed. Legacy
			// pruning could remove the attempt first, leaving the receipt
			// as the only proof of the accepted command.
			key, err := store.PagedData(v, store.Attempts, attempt)
			if err == nil {
				a, err := attemptRow(v, store.RowNumber(key))
				if err != nil || expiredAttempt(&a.Attempt, now.Add(-RecordRetention)) {
					return decisionReceipt{}, err
				}
			} else if !errors.Is(err, paged.ErrMissing) {
				return decisionReceipt{}, err
			}
		} else if err != nil {
			return decisionReceipt{}, err
		}
		return receipt, nil
	}
	old := receipt.Round
	if old.Machine != next.Machine {
		return decisionReceipt{}, paged.ErrCorrupt
	}
	if old.Session == next.Session && old.Round == next.Round {
		receipt.Semantic = old.semantic()
		return receipt, nil
	}
	contact := machineContact{session: old.Session, ledger: old.Ledger, round: old.Round}
	if !contact.admits(contract.Checkin{Session: next.Session, PreviousSession: next.PreviousSession, Ledger: next.Ledger, Round: next.Round}) {
		return decisionReceipt{}, command.ErrConflict
	}
	if next.Session != old.Session {
		var retired [2]string
		err := readWorkerJSON(v, store.RetiredSessionKey(next.Machine, next.Session), &retired)
		if err == nil {
			if retired != [2]string{next.Machine, next.Session} {
				return decisionReceipt{}, paged.ErrCorrupt
			}
			return decisionReceipt{}, command.ErrConflict
		}
		if !errors.Is(err, paged.ErrMissing) {
			return decisionReceipt{}, err
		}
	}
	return decisionReceipt{}, nil
}

// Samples become usable only in the term in which the round was accepted.
// A term change forgets placement inputs while keeping the durable grants.
type placementSample struct {
	Lost      bool
	Term      uint64
	Report    contract.Checkin
	Gaps      []time.Duration
	LastSeen  time.Time
	Period    time.Duration
	Preparing bool
	Offered   string `json:",omitempty"`
	BuildRAM  uint64
	ReplanRAM bool
}

func (m *machine) restoreSample(v *paged.View, term uint64, planning bool) error {
	return m.restoreSampleFrom(v, term, planning, nil)
}

func (m *machine) restoreSampleFrom(v *paged.View, term uint64, planning bool, incoming *custodyBase) error {
	var row placementSample
	read := func(step *paged.View) error { return readWorkerJSON(step, workerKey(workerSample, m.rec.ID), &row) }
	var err error
	if planning {
		err = v.ReadStep(read)
	} else {
		err = read(v)
	}
	if errors.Is(err, paged.ErrMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	c := row.Report
	if c.Machine != m.rec.ID || c.Session != m.rec.Session || c.Ledger != m.rec.Ledger {
		return paged.ErrCorrupt
	}
	m.round = c.Round
	if row.Term != term {
		return nil
	}
	// The previous heartbeat supplies custody clocks, gaps and resource
	// readings. Its bulk readiness and cache lists serve planning only.
	// A new heartbeat brings its own bound inventory.
	if planning && c.Evidence != nil {
		if incoming != nil && incoming.report.Evidence != nil && *incoming.report.Evidence == *c.Evidence {
			m.stagingRoot = incoming.stagingRoot
			if err := c.AttachEvidence(incoming.evidence); err != nil {
				return err
			}
		} else if err := v.ReadStep(func(step *paged.View) error { return attachInventory(step, &c, &m.stagingRoot) }); err != nil {
			return err
		}
	}
	m.lost = row.Lost
	m.sample, m.ready, m.cached, m.reported = c.Sample, c.Ready, c.Cached, len(c.Attempts)
	m.period, m.lastSeen, m.gaps = row.Period, row.LastSeen, row.Gaps
	m.custodyIncomplete, m.inFlight = !c.LedgerComplete, c.Incomplete
	m.preparing, m.offered, m.buildRAM, m.replanRAM = row.Preparing, row.Offered, row.BuildRAM, row.ReplanRAM
	m.setupPermits = c.SetupPermits
	m.prewarm, m.environments, m.buildStaging = c.Prewarm, c.Environments, c.BuildStaging
	m.supportsSharedHost, m.publicEnvironments = c.SupportsSharedHost, c.PublicEnvironments
	return nil
}

type leaveRequest struct {
	Machine string `json:"-"`
	Now     bool   `json:"now"`
}

type custodySpill struct {
	log  []byte
	next uint64
}

// A current evidence upload and the previous machine may each occupy the
// full structured input allowance. Bind them in separate, metered reads.
// Neither belongs in a continuation, and retries stop at the receipt
// before selecting or touching either payload.
type custodyBase struct {
	spill           *custodySpill
	spillAllowed    func() error
	packed          bytes.Buffer
	extensions      []paged.Key
	openingMachines map[string]*machine
	limits          map[string]int
	plan            contract.Plan
	buildTiers      map[string]int
	heads           []string // queued openings the plan ranked, and this worker's build lead
	machine         string
	previous        *store.Machine
	report          contract.Checkin
	stagingRoot     *contract.WorkerVersion
	evidence        contract.WorkerEvidence

	planPolicyRevision uint64
	parityGeneration   uint64
}

func (a *adminCommand) bindCustody(ctx context.Context, data *paged.Store, root paged.Root, f command.Facts) error {
	b := new(custodyBase)
	a.custodyBase = b
	switch r := a.value.(type) {
	case leaveRequest:
		b.machine = r.Machine
	case contract.HostOff:
		b.machine = r.Machine
	case contract.SleepNotice:
		b.machine = r.Machine
	case contract.Checkin:
		b.machine, b.report = r.Machine, r
		if r.Evidence != nil {
			err := data.InputStep(ctx, root, func(v *paged.View) error {
				var err error
				b.evidence, err = readWorkerEvidence(v, *r.Evidence)
				if err != nil {
					return err
				}
				b.stagingRoot = b.evidence.StagingRoot
				return b.report.AttachEvidence(b.evidence)
			})
			if err != nil {
				return err
			}
		}
		if err := b.bindPreparation(ctx, data, root, f.Term, a.control, a.returned); err != nil {
			return err
		}
	case contract.AttemptResult:
		b.machine = r.Machine
	case contract.CheckpointPublication:
		b.machine = r.Machine
	case command.Event:
	default:
		return command.ErrFormat
	}
	err := data.InputStep(ctx, root, func(v *paged.View) error {
		if a.op == command.LoseMachine {
			var id bytes.Buffer
			row := store.RowNumber(paged.Key{Seq: a.event.Ordinal})
			if err := store.CopyColumn(v, store.Machines, row, "id", &id); err != nil {
				return err
			}
			b.machine = id.String()
		}
		var rec store.Machine
		found, err := readWorkerRow(v, store.Machines, b.machine, &rec)
		if err != nil || !found {
			return err
		}
		if rec.ID != b.machine {
			return paged.ErrCorrupt
		}
		b.previous = &rec
		return nil
	})
	if err != nil {
		return err
	}
	return data.ReadDecision(ctx, func(v *paged.View) error {
		if v.Root() != root {
			return paged.ErrBase
		}
		return a.bindRows(v, f)
	})
}

// A read-only input is reconstructed from the command's pinned base on
// restart. Only the selected records consume space in the decision image.
// Keep bulk extensions in the resumable phase with their byte cursors.
func (a *adminCommand) bindRows(v *paged.View, f command.Facts) error {
	var state custodyProgress
	c := &paged.Cursor{Phase: custodyLocal}
	s := custodyStep{
		custodyProgress: &state,
		jobStep:         &jobStep{jobProgress: &state.Graph, req: a, c: c, f: f},
		machine:         a.custodyBase.machine,
		selected:        map[string]bool{},
		extensions:      map[uint64]paged.Key{},
	}
	switch report := a.value.(type) {
	case contract.AttemptResult:
		s.ref = report.Ref
	case contract.CheckpointPublication:
		s.ref = report.Ref
	}
	for c.Phase != custodyExtensions {
		if err := v.ReadStep(func(step *paged.View) error {
			s.v = step
			switch c.Phase {
			case custodyLocal, custodyPeers:
				return s.scan()
			case custodyFleet:
				return s.scanFleet()
			case custodyDeletions:
				return s.scanDeletions()
			case custodyHeads:
				return s.scanHeads()
			}
			return paged.ErrCorrupt
		}); err != nil {
			return err
		}
	}
	for _, row := range slices.Sorted(maps.Keys(s.extensions)) {
		a.custodyBase.extensions = append(a.custodyBase.extensions, s.extensions[row])
	}
	return nil
}

// Control records for the engaged jobs are bound one read step at a
// time. Both scans can cross any number of unrelated live attempts. The
// second includes displaced grants whose settlement belongs to this offer.
const (
	custodyExtensions = iota + 1
	custodyDecide
	custodyIndex
	custodyWrite
	custodyFinish
	custodyRelease
	custodyStagingKeys
	custodyStagingValues

	custodyLocal
	custodyPeers
	custodyFleet
	custodyDeletions
	custodyHeads
	custodySpillLog
)

const (
	custodyInput = 100 + iota
	custodyOutput
	custodyStaging
)

type custodyProgress struct {
	After                    paged.Key
	Deletion, Preparation    uint64
	Inputs, Outputs, Page    uint64
	Output, Kept, Checkpoint uint64
	Offset                   uint32
	Graph                    jobProgress
	LimitedOffer             bool
	// Appended to the fixed-width program. Older checkpoints have zero here.
	StagingCount uint64
}

// peerSlot carries only the fields needed to order project slots. An
// unrelated worker's attempt must never enter the local custody write set.
type peerSlot struct {
	Attempt      int       `json:",omitempty"`
	Class        string    `json:",omitempty"`
	Group        string    `json:",omitempty"`
	Stopping     bool      `json:",omitempty"`
	ReleaseBy    time.Time `json:",omitzero"`
	Job, Project string
	GrantedAt    time.Time
	Order        int
	Unsent       bool
}

type custodyStep struct {
	selected     map[string]bool
	extensions   map[uint64]paged.Key
	peerAttempts map[string]*store.Attempt
	slots        []peerSlot
	*custodyProgress
	*jobStep
	machine        string
	ref            contract.AttemptRef
	output         bytes.Buffer
	writes         []checkinWrite
	sizes          map[string]uint64
	advertisements map[contract.AttemptRef]*launchBasis
	retained       map[contract.AttemptRef]store.PagedAttempt
}

type custodyInputRow struct {
	ReadOnlyPeer    bool                       `json:",omitempty"`
	Measurement     *stagingMeasurement        `json:",omitempty"`
	Slot            *peerSlot                  `json:",omitempty"`
	Extension       *store.RegisteredExtension `json:",omitempty"`
	Head            *pagedJob                  `json:",omitempty"`
	Peer            *custodyPeer               `json:",omitempty"`
	Retained        *store.PagedAttempt        `json:",omitempty"`
	CheckpointBytes uint64                     `json:",omitempty"`
	FileBytes       uint64                     `json:",omitempty"`
	Grant           store.PagedAttempt         `json:",omitzero"`
	Job             pagedJob                   `json:",omitzero"`
	Usage           store.Use                  `json:",omitzero"`
	Basis           *launchBasis               `json:",omitempty"`
}

type custodyEffects struct {
	returned     bool
	peerAttempts map[string]*store.Attempt
	forget       string
	slots        []peerSlot
	authorize    func(*contract.Directive, *contract.CheckinReply) (bool, error)
	seed         [32]byte
	retained     []contract.AttemptReport
	Misses       []capacityRow
	Logs         []store.LogRow
}

type checkinWrite struct {
	Key  paged.Key
	Data json.RawMessage
}

func (s *custodyStep) stageWrite(key paged.Key, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	s.writes = append(s.writes, checkinWrite{key, raw})
	return nil
}

type custodyEdit struct {
	Write         *checkinWrite         `json:",omitempty"`
	Forget        string                `json:",omitempty"`
	Advertisement *launchRecord         `json:",omitempty"`
	Job           *pagedJob             `json:",omitempty"`
	Before        jobVersion            `json:",omitempty"`
	Note          string                `json:",omitempty"`
	Visit         *jobTask              `json:",omitempty"`
	Grant         *store.PagedAttempt   `json:",omitempty"`
	Machine       *store.Machine        `json:",omitempty"`
	Project       string                `json:",omitempty"`
	Usage         *store.Use            `json:",omitempty"`
	Observation   *contract.Observation `json:",omitempty"`
	Miss          *capacityRow          `json:",omitempty"`
	File          *contract.FileRef     `json:",omitempty"`
	Drop          *contract.FileRef     `json:",omitempty"`
	Log           *store.LogRow         `json:",omitempty"`
}

func (a *adminCommand) custody(v *paged.View, t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	if c.Phase == custodyRelease {
		return false, a.releaseBuilders(v, t, c)
	}
	if c.Phase == custodyFinish {
		return a.jobs(v, t, c, f)
	}
	var state custodyProgress
	if err := c.LoadProgram(&state); err != nil {
		return false, err
	}
	s := custodyStep{custodyProgress: &state, jobStep: &jobStep{jobProgress: &state.Graph, req: a, v: v, tx: t, c: c, f: f, now: time.Unix(0, f.Clock).UTC()}}
	if a.custodyBase != nil {
		s.machine = a.custodyBase.machine
	}
	switch report := a.value.(type) {
	case contract.AttemptResult:
		s.ref = report.Ref
	case contract.PipelineSettlement:
		s.ref = report.Ref
	case contract.CheckpointPublication:
		s.ref = report.Ref
	}
	var err error
	switch c.Phase {
	case custodyExtensions:
		err = s.scanExtension()
	case custodyStagingKeys, custodyStagingValues:
		err = s.readStaging()
	case custodyDecide:
		err = s.writeDecision()
	case custodySpillLog:
		err = s.writeSpill()
	case custodyIndex:
		err = s.jobStep.advance()
		if s.Phase == jobDequeue {
			c.Phase = custodyWrite
		}
	case custodyWrite:
		err = s.persistEdit()
	default:
		return false, paged.ErrCorrupt
	}
	if err != nil || c.Phase == custodyFinish {
		return false, err
	}
	return false, c.SaveProgram(state)
}

// Ordinary rounds retain the exact edit order and seal of the rolling
// predecessor. When a round spans steps, checkpoint only private log pages
// until the entire log is present. Reopening can then derive the same bytes
// from the original sample, grants and command, skipping the durable prefix.
func (s *custodyStep) writeDecision() error {
	if err := s.decide(); err != nil {
		return err
	}
	b := s.tx.Batch()
	available := b.RemainingPages()
	pages := (s.output.Len() + paged.PageSize - 1) / paged.PageSize
	for _, w := range s.writes {
		pages += (len(w.Data) + paged.PageSize - 1) / paged.PageSize
	}
	if s.req.op != command.Checkin || pages <= available {
		for _, w := range s.writes {
			if err := b.Put(w.Key, 0, int64(len(w.Data)), bytes.NewReader(w.Data)); err != nil {
				return err
			}
		}
		return writeCustodyPages(b, custodyOutput, &s.Outputs, s.output.Bytes())
	}
	if err := s.buildSpill(); err != nil {
		return err
	}
	// The decision can use every page for reads. Start writing on a
	// fresh step with the same budget on both the leader and replay.
	s.c.Phase = custodySpillLog
	return nil
}

func (s *custodyStep) buildSpill() error {
	base := s.req.custodyBase
	if base.spillAllowed != nil {
		if err := base.spillAllowed(); err != nil {
			return err
		}
	}
	for i := range s.writes {
		if err := s.enqueueEdit(custodyEdit{Write: &s.writes[i]}); err != nil {
			return err
		}
	}
	base.spill = &custodySpill{log: s.output.Bytes(), next: s.c.Phase}
	return nil
}

func (s *custodyStep) writeSpill() error {
	base := s.req.custodyBase
	b := s.tx.Batch()
	if base.spill == nil {
		// Only the log prefix has changed since custodyDecide. Regenerate
		// the same bytes on the private snapshot before appending to it.
		err := b.RebuildInput(func(v *paged.View) error {
			s.v = v
			return s.decide()
		})
		if err != nil {
			return err
		}
		if err := s.buildSpill(); err != nil {
			return err
		}
		s.c.Phase = custodySpillLog
	}
	spill := base.spill
	offset := s.Outputs * paged.PageSize
	if offset >= uint64(len(spill.log)) {
		return paged.ErrCorrupt
	}
	pending := spill.log[offset:]
	chunk := b.RemainingPages() * paged.PageSize
	if len(pending) > chunk {
		pending = pending[:chunk]
	} else {
		s.c.Phase = spill.next
		base.spill = nil
	}
	return writeCustodyPages(b, custodyOutput, &s.Outputs, pending)
}

func custodyPage(owner, number uint64) paged.Key {
	return paged.Key{Space: paged.Work, Owner: owner, Seq: number}
}

// Working records can span pages. The fixed cursor holds only page and
// byte offsets. A whole decision shares the normal step meter.
func writeCustodyPages(b *paged.Batch, index uint64, count *uint64, data []byte) error {
	for len(data) > 0 {
		n := min(len(data), paged.PageSize)
		*count++
		if err := b.Put(custodyPage(index, *count), 0, int64(n), bytes.NewReader(data[:n])); err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func (s *custodyStep) addInput(row custodyInputRow) error {
	if s.tx == nil {
		// bindRows already meters each read against the pinned root.
		// These rows never go through the decision step's page budget.
		return json.NewEncoder(&s.req.custodyBase.packed).Encode(row)
	}
	var data bytes.Buffer
	if err := json.NewEncoder(&data).Encode(row); err != nil {
		return err
	}
	return s.appendInput(data.Bytes())
}

func (s *custodyStep) appendInput(part []byte) error {
	var data bytes.Buffer
	if s.Inputs != 0 {
		if err := s.v.Copy(custodyPage(custodyInput, s.Inputs), &data); err != nil {
			return err
		}
		s.Inputs--
	}
	// Reserve the packed decision image across all scans, including
	// repeated reads of the same value. No individual row resets it.
	if uint64(data.Len()+len(part))+s.Inputs*paged.PageSize > paged.StepPages*paged.PageSize {
		return fmt.Errorf("%w: custody input pages exceed one step", paged.ErrBusy)
	}
	data.Write(part)
	return writeCustodyPages(s.tx.Batch(), custodyInput, &s.Inputs, data.Bytes())
}

func readWorkerRow(v *paged.View, table, id string, dst any) (bool, error) {
	key, err := store.PagedData(v, table, id)
	if errors.Is(err, paged.ErrMissing) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, readWorkerJSON(v, key, dst)
}

func readWorkerJSON(v *paged.View, key paged.Key, dst any) error {
	var data bytes.Buffer
	if err := v.CopyStructured(key, &data); err != nil {
		return err
	}
	return json.Unmarshal(data.Bytes(), dst)
}

func attachInventory(v *paged.View, c *contract.Checkin, root **contract.WorkerVersion) error {
	if c.Evidence == nil {
		return nil
	}
	bulk, err := readWorkerEvidence(v, *c.Evidence)
	if err != nil {
		return err
	}
	if root != nil {
		*root = bulk.StagingRoot
	}
	return c.AttachEvidence(bulk)
}

func readWorkerEvidence(v *paged.View, version contract.WorkerVersion) (contract.WorkerEvidence, error) {
	var bulk contract.WorkerEvidence
	key := workerKey(workerEvidence, version.Digest)
	row, err := v.Seek(key)
	if err != nil || row.Key != key || row.Size != version.Bytes || hex.EncodeToString(row.Digest[:]) != version.Digest {
		return bulk, command.ErrConflict
	}
	err = readWorkerJSON(v, key, &bulk)
	return bulk, err
}

func (s *custodyStep) scan() error {
	after, data, err := store.NextLiveAttempt(s.v, s.custodyProgress.After)
	if err == io.EOF {
		s.custodyProgress.After = paged.Key{}
		s.c.Phase++
		if len(s.selected) == 0 && s.req.custodyBase.openingMachines == nil || s.ref.Job != "" {
			s.c.Phase = custodyFleet
		}
		return nil
	}
	if err != nil {
		return err
	}
	last := s.custodyProgress.After
	s.custodyProgress.After = after
	if data == (paged.Key{}) {
		return nil
	}
	var row custodyInputRow
	a := &row.Grant
	if err := readWorkerJSON(s.v, data, a); err != nil {
		return err
	}
	if !a.Live() {
		return paged.ErrCorrupt
	}
	local := a.Machine == s.machine
	if s.ref.Job == "" && a.KeptRef != 0 {
		key := paged.Key{Space: paged.Attempt, Owner: a.KeptRef, Seq: 1}
		match, done, err := s.v.MatchStrings(key, &s.c.Scan, [2]string{"machine", s.machine})
		if err != nil || !done {
			s.custodyProgress.After = last
			return err
		}
		local = match == 1
	}
	slotOnly := false
	if s.ref.Job != "" {
		if a.Ref.Job != s.ref.Job {
			return nil
		}
	} else if s.c.Phase == custodyLocal {
		if !local {
			return nil
		}
		s.selected[a.Ref.Job] = true
	} else {
		if local {
			return nil
		}
		if !s.selected[a.Ref.Job] {
			if !s.LimitedOffer && s.req.custodyBase.openingMachines == nil {
				return nil
			}
			row.ReadOnlyPeer = s.req.custodyBase.openingMachines != nil
			slotOnly = !row.ReadOnlyPeer
		}
	}
	if a.KeptRef != 0 {
		if err := restoreAttempt(s.v, a, 3); err != nil {
			return err
		}
	}
	job, err := loadWorkerJob(s.v, a.Ref.Job)
	if err != nil {
		return err
	}
	if slotOnly {
		grouped := job.Parent != ""
		if !a.Executable() || job.State.Terminal() || job.Attempt != a.Ref.Attempt || !grouped && s.req.custodyBase.limits[job.Spec.Project] == 0 {
			return nil
		}
		slot := &peerSlot{Job: job.ID, Project: job.Spec.Project, GrantedAt: a.GrantedAt, Order: a.GrantOrder, Unsent: a.Unsent}
		slot.Attempt, slot.Class, slot.Group = a.Ref.Attempt, job.Spec.Class, job.Parent
		slot.Stopping, slot.ReleaseBy = a.Stop != nil || !a.WorkerStopAt.IsZero(), a.ReleaseBy
		return s.addInput(custodyInputRow{Slot: slot})
	}
	if err := s.selectExtension(job); err != nil {
		return err
	}
	row.Job = *job
	if s.req.op == command.Checkin {
		basis, size, err := launchRanges(s.v, *job)
		if err != nil {
			return err
		}
		row.FileBytes, row.CheckpointBytes = size, basis.CheckpointBytes
		if local && a.Executable() && !a.Reported && a.Stop == nil {
			if a.Unsent && (s.req.custodyBase.limits[job.Spec.Project] > 0 || job.Parent != "") {
				s.LimitedOffer = true
			}
			key := workerKey(workerLaunch, store.AttemptID(a.Ref))
			rec, err := s.v.Seek(key)
			if err != nil && err != io.EOF {
				return err
			}
			if rec.Key == key {
				basis.Prior = rec.Digest
			}
			row.Basis = basis
		}
	}
	if _, err := readWorkerRow(s.v, store.Usage, job.Spec.Project, &row.Usage); err != nil {
		return err
	}
	return s.addInput(row)
}

// Terminal memory and repeated-refusal decisions are fleet-wide. Include
// even machines with no active grant. StaticFit reads the registered
// hardware, reserve and storage ceilings, not tool probes or cache lists.
type custodyPeer struct {
	Record   store.Machine
	Sample   contract.Sample
	LastSeen time.Time
	Period   time.Duration
	Lost     bool
}

func (s *custodyStep) scanFleet() error {
	n, more, err := store.NextRow(s.v, store.Machines, s.custodyProgress.After)
	if err != nil {
		return err
	}
	if !more {
		s.custodyProgress.After = paged.Key{}
		s.c.Phase = custodyDeletions
		return nil
	}
	s.custodyProgress.After = store.AfterRow(store.Machines, n)
	var id bytes.Buffer
	if err := store.CopyColumn(s.v, store.Machines, n, "id", &id); err != nil {
		return err
	}
	if id.String() == s.machine {
		return nil
	}
	m := new(machine)
	if err := readWorkerJSON(s.v, store.Column(store.Machines, n, "data"), &m.rec); err != nil {
		return err
	}
	if m.rec.ID != id.String() {
		return paged.ErrCorrupt
	}
	if err := m.restoreSample(s.v, s.f.Term, false); err != nil {
		return err
	}
	inv := &m.rec.Inventory
	inv.Tools, inv.ToolsAsked, inv.ToolVersions = nil, nil, nil
	for i := range inv.Lanes {
		inv.Lanes[i].Tools, inv.Lanes[i].ToolsAsked, inv.Lanes[i].ToolVersions = nil, nil, nil
	}
	return s.addInput(custodyInputRow{Peer: &custodyPeer{Record: m.rec, Sample: m.sample, LastSeen: m.lastSeen, Period: m.period, Lost: m.lost}})
}

// A private deletion can arrive after the grant has left the live set.
// A migrated row may own an arbitrarily large kept-file dictionary.
// Use its indexed control and the same file-free source as the live walk.
func readCustodyAttempt(v *paged.View, ref contract.AttemptRef) (store.PagedAttempt, bool, error) {
	a, ok, err := readAttemptControl(v, ref)
	if err != nil || !ok {
		return a, ok, err
	}
	if a.KeptRef != 0 {
		if err := restoreAttempt(v, &a, 3); err != nil {
			return a, false, err
		}
		if a.Ref != ref {
			return a, false, paged.ErrCorrupt
		}
	}
	return a, true, nil
}

// The control record owns release and start time even while retention
// removes the immutable source used for full custody reconciliation.
func readAttemptControl(v *paged.View, ref contract.AttemptRef) (store.PagedAttempt, bool, error) {
	var a store.PagedAttempt
	// A detached attempt may still own storage, but no longer has
	// custody. Never restore its partially reclaimed source slots.
	if _, err := store.PagedData(v, store.Jobs, ref.Job); errors.Is(err, paged.ErrMissing) {
		return a, false, nil
	} else if err != nil {
		return a, false, err
	}
	data, err := store.PagedData(v, store.Attempts, store.AttemptID(ref))
	if errors.Is(err, paged.ErrMissing) {
		return a, false, nil
	}
	if err != nil {
		return a, false, err
	}
	a, err = attemptRow(v, store.RowNumber(data))
	if err != nil {
		return a, false, err
	}
	if a.Ref != ref {
		return a, false, paged.ErrCorrupt
	}
	return a, true, nil
}

func (s *custodyStep) scanDeletions() error {
	reports := s.req.custodyBase.report.Attempts
	for s.Deletion < uint64(len(reports)) {
		r := reports[s.Deletion]
		s.Deletion++
		if !retainedReport(r, s.req.returned) {
			continue
		}
		a, ok, err := readCustodyAttempt(s.v, r.Ref)
		if err != nil || !ok || a.Live() {
			return err
		}
		return s.addInput(custodyInputRow{Retained: &a})
	}
	s.c.Phase = custodyHeads
	return nil
}

// Openings ranked ahead of grants and builds are read-only inputs. Their
// number follows the fleet's openings, not the queue's length.
func (s *custodyStep) scanHeads() error {
	base := s.req.custodyBase
	if s.Preparation >= uint64(len(base.heads)) {
		s.c.Phase = custodyExtensions
		return nil
	}
	id := base.heads[s.Preparation]
	s.Preparation++
	j, err := loadWorkerJob(s.v, id)
	if err != nil {
		return err
	}
	if err := s.selectExtension(j); err != nil {
		return err
	}
	return s.addInput(custodyInputRow{Head: j})
}

// One immutable registration per operation, even when every piece uses
// the same lock. The work index holds a key, never the bundle itself.
func (s *custodyStep) selectExtension(j *pagedJob) error {
	if j.State.Terminal() || j.Spec.ExtensionDigest == "" {
		return nil
	}
	key, err := store.WorkerExtension(s.v, j.Spec.ExtensionDigest)
	if err != nil {
		return err
	}
	row := key.Seq
	if key.Space == paged.Extension {
		row = key.Owner
	}
	s.extensions[row] = key
	return nil
}

// Persist the verified byte position and packed prefix together. An
// interrupted read resumes on the same object, including in a JSON string.
func (s *custodyStep) scanExtension() error {
	keys := s.req.custodyBase.extensions
	if s.Preparation >= uint64(len(keys)) {
		s.c.Phase = custodyDecide
		if s.req.custodyBase.stagingRoot != nil {
			s.c.Phase = custodyStagingKeys
		}
		return nil
	}
	source := keys[s.Preparation]
	scan := &s.c.Pair[0]
	var part bytes.Buffer
	if scan.Offset == 0 {
		part.WriteString(`{"Extension":`)
	}
	done, err := s.v.Reduce(source, &part, scan)
	if err != nil {
		return err
	}
	if done {
		part.WriteString("}\n")
		s.Preparation++
	}
	return s.appendInput(part.Bytes())
}

func (s *custodyStep) image(q *Queue, jobs map[string]pagedJob, grants map[string]store.PagedAttempt) error {
	if rec := s.req.custodyBase.previous; rec != nil {
		m := &machine{rec: *rec}
		if err := m.restoreSample(s.v, s.f.Term, false); err != nil {
			return err
		}
		q.machines[m.rec.ID] = m
	}
	if state := s.req.control; state != nil {
		q.policy, q.policyDoc, q.approvals = state.policy, state.doc, state.approvals
	} else if err := readPolicy(s.v, q); err != nil {
		return err
	}
	if s.req.control == nil && s.req.returned {
		var err error
		q.approvals, err = readApprovals(s.v)
		if err != nil {
			return err
		}
	}
	// The reply names the approved release, so workers can upgrade.
	if _, err := readWorkerRow(s.v, store.Settings, contract.SettingRelease, &q.fleet); err != nil {
		return err
	}
	s.retained = map[contract.AttemptRef]store.PagedAttempt{}
	var data bytes.Buffer
	for n := uint64(1); n <= s.Inputs; n++ {
		if err := s.v.Copy(custodyPage(custodyInput, n), &data); err != nil {
			return err
		}
	}
	s.advertisements = make(map[contract.AttemptRef]*launchBasis)
	// Staging and decision each need a fresh reader over the bound rows.
	bound := bytes.NewReader(s.req.custodyBase.packed.Bytes())
	decoder := json.NewDecoder(io.MultiReader(bound, &data))
	for decoder.More() {
		var row custodyInputRow
		if err := decoder.Decode(&row); err != nil {
			return err
		}
		if row.Measurement != nil {
			if s.sizes == nil {
				s.sizes = map[string]uint64{}
			}
			s.sizes[row.Measurement.Key] = row.Measurement.Size
			continue
		}
		if row.Slot != nil {
			s.slots = append(s.slots, *row.Slot)
			continue
		}
		if ext := row.Extension; ext != nil {
			q.exts[ext.Digest] = ext.Extension
			continue
		}
		if j := row.Head; j != nil {
			if _, active := jobs[j.ID]; !active {
				jobs[j.ID] = *j
			}
			continue
		}
		if peer := row.Peer; peer != nil {
			q.machines[peer.Record.ID] = &machine{rec: peer.Record, sample: peer.Sample, lastSeen: peer.LastSeen, period: peer.Period, lost: peer.Lost}
			continue
		}
		if row.Retained != nil {
			s.retained[row.Retained.Ref] = *row.Retained
			continue
		}
		id := store.AttemptID(row.Grant.Ref)
		if row.Basis != nil {
			s.advertisements[row.Grant.Ref] = row.Basis
		}
		if row.ReadOnlyPeer {
			if s.peerAttempts == nil {
				s.peerAttempts = map[string]*store.Attempt{}
			}
			s.peerAttempts[id] = &row.Grant.Attempt
		} else {
			grants[id], q.attempts[id] = row.Grant, &row.Grant.Attempt
		}
		j := &row.Job.Job
		j.PagedFileBytes, j.PagedCheckpointBytes = row.FileBytes, row.CheckpointBytes
		jobs[j.ID] = row.Job
		q.usage[j.Spec.Project] = row.Usage
	}
	for _, id := range slices.Sorted(maps.Keys(jobs)) {
		j := jobs[id]
		if j.State.Terminal() {
			continue
		}
		q.jobs[id] = &j.Job
		digest := j.Spec.ExtensionDigest
		if _, loaded := q.exts[digest]; digest != "" && !loaded {
			return paged.ErrCorrupt
		}
		if state := s.req.control; state != nil {
			entry := state.byID[id]
			if entry == nil {
				return paged.ErrCorrupt
			}
			q.useCompiled(entry)
		} else {
			q.compile(id, j.Spec)
		}
	}
	return nil
}

func (s *custodyStep) decide() error {
	q := queueImage(Config{Clock: contract.NewFakeClock(s.now), Variants: environment.Variants, Planner: s.req.places, FileRetention: DefaultFileRetention})
	q.legacyPlacement = !s.req.returned
	q.legacyResume = q.legacyPlacement && s.f.Placement == 0
	q.openedAt = time.Unix(0, s.f.OpenedAt).UTC()
	q.plan, q.planPolicyRevision = s.req.custodyBase.plan, s.req.custodyBase.planPolicyRevision
	q.buildTiers = s.req.custodyBase.buildTiers
	jobs := map[string]pagedJob{}
	grants := map[string]store.PagedAttempt{}
	if err := s.image(q, jobs, grants); err != nil {
		return err
	}
	for id, m := range s.req.custodyBase.openingMachines {
		if id != s.machine {
			q.machines[id] = m
		}
	}
	effects := custodyEffects{returned: s.req.returned, seed: s.f.Seed, slots: s.slots, peerAttempts: s.peerAttempts}
	var write *txn
	d := decision{queueView: queueView{Queue: q}, change: func(fn func(*txn) error) error {
		var err error
		write, err = s.stage(q, func(w *txn) error {
			w.custody = &effects
			w.rows = map[string]*store.Job{}
			for id, row := range jobs {
				w.rows[id] = &row.Job
			}
			return fn(w)
		})
		if err == nil && write != nil && s.req.op == command.SetHostOff {
			write.install()
		}
		return err
	}}
	var result any
	switch report := s.req.value.(type) {
	case leaveRequest:
		waiting, err := d.leave(report.Machine, report.Now)
		if err != nil {
			return err
		}
		result = waiting
	case contract.HostOff:
		state, err := d.setHostOff(report)
		if err != nil {
			return err
		}
		result = state
	case contract.SleepNotice:
		var last placementSample
		if err := readWorkerJSON(s.v, workerKey(workerSample, s.machine), &last); err != nil && !errors.Is(err, paged.ErrMissing) {
			return err
		}
		if report.Round != 0 && last.Report.Session == report.Session && report.Round < last.Report.Round {
			return contract.ErrStale
		}
		if err := d.sleep(report); err != nil {
			return err
		}
		if err := s.markLost(q.machines[s.machine]); err != nil {
			return err
		}
	case command.Event:
		if err := s.loseMachine(d, report); err != nil {
			return err
		}
	case contract.Checkin:
		m := q.machines[report.Machine]
		var previous string
		if m != nil {
			previous = m.rec.Session
			bound := machineContact{session: previous, ledger: m.rec.Ledger, previous: m.rec.Previous}
			if !bound.admits(report) {
				return command.ErrConflict
			}
		}
		// A retransmission can carry a reading frozen before an outage.
		if report.Retry {
			report.Sample.MemoryStale = true
		}
		small := q.diskReport(report)
		report = s.req.custodyBase.report
		if s.req.custodyBase.stagingRoot != nil {
			report.BuildStaging = s.sizes
			if report.BuildStaging == nil {
				report.BuildStaging = map[string]uint64{}
			}
		}
		report.Sample = small.Sample
		if report.Incomplete && m == nil {
			report.Inventory = &contract.Inventory{}
		}
		effects.authorize = func(d *contract.Directive, reply *contract.CheckinReply) (bool, error) {
			return s.authorize(report, d, reply)
		}
		var reply contract.CheckinReply
		changed, err := d.reconcileCheckin(report, s.now, &reply)
		if err != nil {
			return err
		}
		for _, r := range effects.retained {
			row, found := s.retained[r.Ref]
			if err := acknowledgeRetained(&row.Attempt, found, report, r, &reply, func(*store.Attempt) error {
				if err := s.enqueueEdit(custodyEdit{Grant: &row}); err != nil {
					return err
				}
				if row.PipelineParent != "" {
					s.pending = append(s.pending, jobTask{ID: row.PipelineParent, Resident: row.Ref.Job, Attempt: row.Ref.Attempt, Op: ackPipelineDeletion})
				}
				return nil
			}); err != nil {
				return err
			}
		}
		if write != nil {
			write.install()
		}
		if previous != "" && previous != report.Session {
			if err := s.stageWrite(store.RetiredSessionKey(s.machine, previous), [2]string{s.machine, previous}); err != nil {
				return err
			}
		}
		if s.f.Arrival > s.f.Clock {
			return command.ErrFormat
		}
		arrived := time.Unix(0, s.f.Arrival).UTC()
		placed := report
		if report.Incomplete && previous == report.Session {
			last, err := s.lastEvidence(report)
			if err != nil {
				return err
			}
			if last != nil {
				placed.CarryEvidence(*last)
				small.CarryEvidence(*last)
			}
		}
		q.publishContact(placed, arrived, changed, &reply)
		m = q.machines[s.machine]
		sample := placementSample{Term: s.f.Term, Report: small, LastSeen: arrived, Gaps: m.gaps, Period: m.period, Preparing: m.preparing, Offered: m.offered, BuildRAM: m.buildRAM, ReplanRAM: m.replanRAM}
		if err := s.stageWrite(workerKey(workerSample, s.machine), sample); err != nil {
			return err
		}
		// Only the authorizing call reads the applied action set. Duplicate
		// lookups receive the acknowledgement vector in the round receipt.
		if len(report.Environments) == 0 {
			if err := budgetReply(s.stageWrite, report, &reply, s.req.custodyBase); err != nil {
				return err
			}
		} else {
			releasePreparations(report, &reply, nil)
		}
		if err := s.stageWrite(workerKey(workerReply, s.machine), reply); err != nil {
			return err
		}
		result = checkinReceipt{Ledger: report.Ledger, ReleaseAcks: reply.ReleaseAcks, DeletionAcks: reply.DeletionAcks}
	case contract.AttemptResult:
		settled, err := d.publicationFence(report.Ref, report.Machine, report.Session)
		if err != nil {
			return err
		}
		if settled {
			result = "stale"
		} else if err := d.complete(report, s.f.Generation, resultFiles(report), nil); err != nil {
			return err
		}
	case contract.CheckpointPublication:
		settled, err := d.publicationFence(report.Ref, report.Machine, report.Session)
		if err != nil {
			return err
		}
		if settled {
			result = "stale"
		} else if ack, newer := q.checkpointGeneration(report); !newer {
			result = ack
		} else {
			files := checkpointFiles(report)
			if err := q.fenced("checkpoint", s.f.Generation, files); err != nil {
				return err
			}
			// The save it replaces keeps its file list on a page of its own.
			if j := q.jobs[report.Ref.Job]; j.Checkpoint.Whole() {
				old := *j.Checkpoint
				if old.Files, err = readFileRange(s.v, paged.Key{Space: paged.Checkpoint, Owner: jobs[j.ID].CheckpointRef}); err != nil {
					return err
				}
				j.Checkpoint = &old
			}
			result, err = d.acceptCheckpoint(report, files)
			if err != nil {
				return err
			}
		}
	}
	if s.req.op == command.Checkin {
		if err := s.stageWrite(progressKey, result); err != nil {
			return err
		}
	} else if err := s.reply(result); err != nil {
		return err
	}
	s.c.Phase = custodyWrite
	s.Page = 1
	if write == nil {
		if !s.req.returned {
			return nil
		}
		for _, next := range s.pending {
			if err := s.enqueueEdit(custodyEdit{Visit: &next}); err != nil {
				return err
			}
		}
		return nil
	}
	if len(write.jobs) > 0 || s.req.returned && len(s.pending) != 0 {
		s.c.Phase = custodyIndex
		// A start or running report needs the current grant for the
		// ledger. Only cascades and settlements consult the family index.
		s.Phase = jobAttempts
		if len(s.pending) != 0 || slices.ContainsFunc(write.order, func(id string) bool {
			return write.jobs[id].State.Terminal()
		}) {
			s.Phase = jobIndex
		}
	}
	return s.changes(write, jobs, grants)
}

func (s *custodyStep) enqueueEdit(edit custodyEdit) error {
	return json.NewEncoder(&s.output).Encode(edit)
}

func (s *custodyStep) changes(w *txn, jobs map[string]pagedJob, grants map[string]store.PagedAttempt) error {
	if len(w.extra) != 0 {
		return command.ErrFormat
	}
	if w.custody.forget != "" {
		if err := s.enqueueEdit(custodyEdit{Forget: w.custody.forget}); err != nil {
			return err
		}
	}
	for _, id := range w.order {
		row := jobs[id]
		row.Job = *w.jobs[id]
		row.WorkerUpdated = true
		if (s.req.op == command.Complete || s.req.op == command.PipelineSettle) && id == s.ref.Job && len(row.Outputs) > 0 {
			row.OutputRef, s.Output = s.f.Sequence+1, 1
			row.Outputs = nil
		}
		if row.Checkpoint != nil && s.req.op == command.PublishCheckpoint && id == s.ref.Job {
			row.CheckpointRef, s.Checkpoint = s.f.Sequence+1, 1
			if err := store.PutCheckpointFile(s.tx.Batch(), row.CheckpointRef, 0, "", row.Checkpoint.Marker); err != nil {
				return err
			}
		}
		if row.CheckpointRef != 0 && row.Checkpoint != nil && len(row.Checkpoint.Files) > 0 {
			checkpoint := *row.Checkpoint
			checkpoint.Files = nil
			row.Checkpoint = &checkpoint
		}
		if row.SpecRef != 0 {
			row.Spec = store.ControlSpec(row.Spec)
		}
		if row.ProjectRef != 0 {
			row.Spec.Project = ""
		}
		if row.TargetRef != 0 {
			row.Notify = ""
		}
		edit := custodyEdit{Job: &row, Before: w.before[id], Note: w.notes[id]}
		if err := s.enqueueEdit(edit); err != nil {
			return err
		}
	}
	for _, next := range s.pending {
		if err := s.enqueueEdit(custodyEdit{Visit: &next}); err != nil {
			return err
		}
	}
	for _, id := range slices.Sorted(maps.Keys(w.attempts)) {
		grant := grants[id]
		grant.Attempt = *w.attempts[id]
		if s.req.op == command.Complete && grant.Ref == s.ref && len(grant.Kept) > 0 {
			grant.KeptFiles, s.Kept = s.f.Sequence+1, 1
			grant.Kept = nil
		}
		if err := s.enqueueEdit(custodyEdit{Grant: &grant}); err != nil {
			return err
		}
	}
	for _, id := range slices.Sorted(maps.Keys(w.machines)) {
		// The registered inventory or its replacement in this round is
		// immutable. Restore it only while writing the machine, including
		// a displaced peer whose static projection omitted tool probes.
		m := *w.machines[id]
		m.Inventory = contract.Inventory{}
		if err := s.enqueueEdit(custodyEdit{Machine: &m}); err != nil {
			return err
		}
	}
	for _, id := range slices.Sorted(maps.Keys(w.usage)) {
		use := w.usage[id]
		if err := s.enqueueEdit(custodyEdit{Project: id, Usage: &use}); err != nil {
			return err
		}
	}
	for i, o := range w.obs {
		// New grants bind both recipes while placement has the immutable
		// job inputs. The custody projection only needs those identities.
		if !s.req.observationRecipes(&o, grants[store.AttemptID(w.observed[i])], w.observed[i]) && jobs[o.Job].SpecRef != 0 {
			if s.req.importedRecipesPending {
				return importedRecipesPending()
			}
			if s.req.importedRecipes != nil {
				return fmt.Errorf("attempt %v has no prepared observation recipes: %w", w.observed[i], paged.ErrCorrupt)
			}
			o.Work = ""
		}
		if err := s.enqueueEdit(custodyEdit{Observation: &o}); err != nil {
			return err
		}
	}
	for _, ref := range w.see {
		if err := s.enqueueEdit(custodyEdit{File: &ref}); err != nil {
			return err
		}
	}
	for _, ref := range w.drop {
		if err := s.enqueueEdit(custodyEdit{Drop: &ref}); err != nil {
			return err
		}
	}
	for _, miss := range w.custody.Misses {
		if err := s.enqueueEdit(custodyEdit{Miss: &miss}); err != nil {
			return err
		}
	}
	for _, log := range w.custody.Logs {
		if err := s.enqueueEdit(custodyEdit{Log: &log}); err != nil {
			return err
		}
	}
	return nil
}

type observationRecipes struct {
	work, memory contract.WorkKey
}

func (a *adminCommand) observationRecipes(o *contract.Observation, grant store.PagedAttempt, ref contract.AttemptRef) bool {
	recipes := observationRecipes{grant.WorkRecipe, grant.MemoryWork}
	if recipes.work == "" {
		recipes = a.importedRecipes[ref]
	}
	if recipes.work == "" {
		return false
	}
	o.Work = recipes.work
	if len(o.Peaks) > 0 {
		o.MemoryWork = recipes.memory
	}
	return true
}

// Settling a displaced peer's memory stop can advance its fence. Reuse
// the complete registered inventory. A direct read and rewrite of the
// largest one would exceed one step, so checkpoint the write in chunks.
func (s *custodyStep) writePeer(m *store.Machine) (bool, error) {
	key, err := store.PagedData(s.v, store.Machines, m.ID)
	if err != nil {
		return false, err
	}
	var prior store.Machine
	if err := readWorkerJSON(s.v, key, &prior); err != nil {
		return false, err
	}
	if prior.ID != m.ID {
		return false, paged.ErrCorrupt
	}
	m.Inventory = prior.Inventory
	raw, err := json.Marshal(m)
	if err != nil {
		return false, err
	}
	batch := s.tx.Batch()
	done, err := batch.Compose(s.c, bindingData, paged.Part{Text: string(raw)})
	if err != nil || !done {
		return false, err
	}
	n := store.RowNumber(key)
	if _, err := s.tx.BindIndexed(store.Machines, n, store.Column(store.Machines, n, "id"), bindingData); err != nil {
		return false, err
	}
	return true, batch.Delete(bindingData)
}

func (s *custodyStep) persistEdit() error {
	// Build the same output index as seed conversion before any consumer
	// visits. Only the ordinals survive a restart.
	if s.Output > 0 && s.Output <= uint64(len(s.req.outputs)) {
		name := s.req.outputs[s.Output-1]
		ref := s.req.pipelineOutputs[name]
		if s.req.op == command.Complete {
			ref = s.req.value.(contract.AttemptResult).Outputs[name]
		}
		s.Output++
		return store.PutOutput(s.tx.Batch(), s.f.Sequence+1, s.Output-1, name, ref)
	}
	if s.Kept > 0 && s.Kept <= uint64(len(s.req.kept)) {
		name := s.req.kept[s.Kept-1]
		ref := s.req.value.(contract.AttemptResult).Kept[name]
		key := paged.Key{Space: paged.Attempt, Owner: s.f.Sequence + 1, Ordinal: s.Kept}
		s.Kept++
		return putJSON(s.tx.Batch(), key, store.ManifestFile{Name: name, Ref: ref})
	}
	if s.Checkpoint > 0 && s.Checkpoint <= uint64(len(s.req.checkpoint)) {
		name := s.req.checkpoint[s.Checkpoint-1]
		ref := s.req.value.(contract.CheckpointPublication).Checkpoint.Files[name]
		s.Checkpoint++
		return store.PutCheckpointFile(s.tx.Batch(), s.f.Sequence+1, s.Checkpoint-1, name, ref)
	}
	if s.Page > s.Outputs {
		s.c.Phase = custodyFinish
		s.Phase = jobDequeue
		return s.c.SaveProgram(*s.jobProgress)
	}
	pageBefore, offsetBefore := s.Page, s.Offset
	var data bytes.Buffer
	for {
		var page bytes.Buffer
		if err := s.v.Copy(custodyPage(custodyOutput, s.Page), &page); err != nil {
			return err
		}
		if int(s.Offset) >= page.Len() {
			return paged.ErrCorrupt
		}
		page.Next(int(s.Offset))
		part, err := page.ReadBytes('\n')
		data.Write(part)
		if page.Len() == 0 {
			s.Page++
			s.Offset = 0
		} else {
			s.Offset += uint32(len(part))
		}
		if err == nil {
			break
		}
		if err != io.EOF || s.Page > s.Outputs {
			return paged.ErrCorrupt
		}
	}
	var edit custodyEdit
	if err := json.Unmarshal(data.Bytes(), &edit); err != nil {
		return err
	}
	persist := func(key paged.Key, raw []byte) error {
		b := s.tx.Batch()
		if s.c.Build.Object == 0 && len(raw) <= b.RemainingPages()*paged.PageSize {
			return b.Put(key, 0, int64(len(raw)), bytes.NewReader(raw))
		}
		done, err := b.Compose(s.c, key, paged.Part{Text: string(raw)})
		if !done {
			s.Page, s.Offset = pageBefore, offsetBefore
		}
		return err
	}
	switch {
	case edit.Write != nil:
		return persist(edit.Write.Key, edit.Write.Data)
	case edit.Forget != "":
		for _, index := range []uint64{workerSample, workerPlan} {
			key := workerKey(index, edit.Forget)
			r, err := s.v.Seek(key)
			if err != nil && err != io.EOF {
				return err
			}
			if r.Key == key {
				if err := s.tx.Batch().Delete(key); err != nil {
					return err
				}
			}
		}
		return s.tx.Delete(store.Machines, edit.Forget)
	case edit.Advertisement != nil:
		key := workerKey(workerLaunch, store.AttemptID(edit.Advertisement.Header.Launch.Ref))
		raw, err := json.Marshal(edit.Advertisement)
		if err != nil {
			return err
		}
		return persist(key, raw)
	case edit.Job != nil:
		return s.save(*edit.Job, edit.Before, edit.Note)
	case edit.Visit != nil:
		return s.push(*edit.Visit)
	case edit.Machine != nil:
		if s.req.op == command.Tick || edit.Machine.ID != s.machine {
			done, err := s.writePeer(edit.Machine)
			if !done {
				s.Page, s.Offset = pageBefore, offsetBefore
			}
			return err
		}
		base := s.req.custodyBase
		if base.report.Inventory != nil {
			edit.Machine.Inventory = *base.report.Inventory
		} else if base.previous != nil {
			edit.Machine.Inventory = base.previous.Inventory
		}
		return writeRow(s.tx, store.Machines, edit.Machine.ID, edit.Machine)
	case edit.Grant != nil:
		a := edit.Grant
		if err := putRestoredAttempt(s.tx, a); err != nil {
			return err
		}
		key, err := s.jobKey(activeAttempt, a.Ref.Job)
		if err != nil {
			return err
		}
		key.Ordinal = grantOrder(a.Ref.Attempt)
		data, err := store.PagedData(s.v, store.Attempts, store.AttemptID(a.Ref))
		if err != nil {
			return err
		}
		return s.tx.Batch().Link(key, 0, data)
	case edit.Usage != nil:
		row, err := s.tx.StageUsage(0, paged.Key{}, edit.Project, *edit.Usage)
		if err != nil {
			return err
		}
		return putJSON(s.tx.Batch(), paged.Key{Space: paged.Work, Owner: dirtyUsage, Seq: uint64(row)}, true)
	case edit.File != nil:
		return s.see(*edit.File)
	case edit.Drop != nil:
		return dropFile(s.tx, *edit.Drop, s.f.Clock)
	case edit.Observation != nil:
		return appendPaged(s.tx, store.Observations, edit.Observation, edit.Observation.At.UnixNano())
	case edit.Miss != nil:
		return appendPaged(s.tx, store.CapacityMisses, edit.Miss, edit.Miss.At.UnixNano())
	case edit.Log != nil:
		return appendPaged(s.tx, store.Logs, edit.Log, edit.Log.Job, edit.Log.At.UnixNano())
	}
	return paged.ErrCorrupt
}

// Once a restored attempt changes, the new control is authoritative.
// Reapplying the seed projection would lose a later stop or replacement.
func putRestoredAttempt(t *store.PagedTx, a *store.PagedAttempt) error {
	if a.KeptRef != 0 {
		k := paged.Key{Space: paged.Attempt, Owner: a.KeptRef}
		old, err := t.Batch().View().Seek(k)
		if err != nil && err != io.EOF {
			return err
		}
		if old.Key == k {
			if err := t.Batch().Delete(k); err != nil {
				return err
			}
		}
		a.KeptRef = 0
	}
	return t.PutAttempt(a)
}

func appendPaged(t *store.PagedTx, table string, value any, cols ...any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = t.Append(table, int64(len(raw)), bytes.NewReader(raw), cols...)
	return err
}

// Only an exact, freshly applied root may supply actions. A read of an
// older receipt, including from a sealed standalone export, supplies the
// release vectors under the serving authority's current binding.
func (r decisionReceipt) checkinReply(v *paged.View, binding contract.CheckinBinding, committed *paged.Root) (contract.CheckinReply, error) {
	var reply contract.CheckinReply
	if r.Round == nil || binding.Term < v.Root().Term || binding.Cluster == "" {
		return reply, paged.ErrBase
	}
	fence := r.Round
	binding.Machine, binding.Session, binding.Ledger, binding.Round = fence.Machine, fence.Session, fence.Ledger, fence.Round
	binding.Replayed = committed == nil
	if binding.Replayed {
		var saved checkinReceipt
		if err := json.Unmarshal(r.Result, &saved); err != nil {
			return reply, err
		}
		reply.ReleaseAcks, reply.DeletionAcks = saved.ReleaseAcks, saved.DeletionAcks
		reply.Period, reply.CustodyProofs = busyPeriod, true
	} else {
		if *committed != v.Root() || committed.Sequence != r.Sequence || committed.Term != binding.Term {
			return reply, paged.ErrBase
		}
		if err := readWorkerJSON(v, workerKey(workerReply, fence.Machine), &reply); err != nil {
			return contract.CheckinReply{}, err
		}
	}
	reply.Binding = &binding
	reply.Demand = r.Demand
	if !reply.FitsControl() {
		return contract.CheckinReply{}, command.ErrLimit
	}
	return reply, nil
}

// Include the binding and reserve maximum term and cluster widths before
// accepting an action set. Overflow aborts the private result as a whole.
func budgetReply(put func(paged.Key, any) error, c contract.Checkin, r *contract.CheckinReply, base *custodyBase) error {
	bound := *r
	bound.Binding = &contract.CheckinBinding{Cluster: strings.Repeat("f", 64), Term: ^uint64(0), Machine: c.Machine, Ledger: c.Ledger, Session: c.Session, Round: c.Round, Replayed: true}
	bound.Demand = &contract.DemandVersion{Root: strings.Repeat("f", 64), Next: -1 << 63}
	if bound.FitsControl() {
		return nil
	}
	details := contract.WorkerDetails{ReleasePreparations: r.ReleasePreparations, Machine: c.Machine, Session: c.Session, Ledger: c.Ledger, DiskNeed: r.DiskNeed, ProductionDisk: r.ProductionDisk, Tools: r.Tools, Recipe: r.Recipe}
	if details.Recipe != nil {
		details.PolicyRevision = base.planPolicyRevision
		details.ParityGeneration = base.parityGeneration
	}
	data, err := json.Marshal(details)
	if err != nil {
		return err
	}
	if len(data) > contract.WorkerEvidenceLimit {
		return command.ErrLimit
	}
	version := contract.VersionOf(data)
	bound.ReleasePreparations = nil
	bound.DiskNeed, bound.ProductionDisk, bound.Tools, bound.Recipe = nil, nil, nil, nil
	bound.Details = &version
	if !bound.FitsControl() {
		return command.ErrLimit
	}
	key := workerKey(workerDetails, version.Digest)
	if err := put(key, json.RawMessage(data)); err != nil {
		return err
	}
	bound.Binding = nil
	bound.Demand = nil
	*r = bound
	return nil
}

func (e *executor) streamDetails(ctx context.Context, version contract.WorkerVersion, w io.Writer) error {
	if version.Bytes <= 0 || version.Bytes > contract.WorkerEvidenceLimit {
		return command.ErrLimit
	}
	// Release the generation pin before an arbitrary transport write.
	var data bytes.Buffer
	err := e.data.Read(ctx, func(v *paged.View) error {
		if err := readDetails(v, version, &data); err != nil {
			return err
		}
		// A reference can outlive the placement policy that authorized it.
		// Recheck the recipe in this generation before releasing any bytes.
		var header struct {
			Recipe           *struct{} `json:"recipe"`
			PolicyRevision   uint64    `json:"policy_revision"`
			ParityGeneration uint64    `json:"parity_generation"`
		}
		if err := json.Unmarshal(data.Bytes(), &header); err != nil {
			return err
		}
		if header.Recipe == nil {
			return nil
		}
		q := &Queue{legacyPlacement: !e.returned, planPolicyRevision: header.PolicyRevision}
		if err := readPolicy(v, q); err != nil {
			return err
		}
		if e.returned {
			generation, err := readParityGeneration(v)
			if err != nil {
				return err
			}
			if generation != header.ParityGeneration {
				return contract.ErrStale
			}
		}
		if !q.currentTransferPlan() {
			return contract.ErrStale
		}
		return nil
	})
	if err != nil {
		return err
	}
	_, err = data.WriteTo(w)
	return err
}

func readDetails(v *paged.View, version contract.WorkerVersion, dst io.Writer) error {
	key := workerKey(workerDetails, version.Digest)
	rec, err := v.Seek(key)
	if err != nil || rec.Key != key || rec.Size != version.Bytes || hex.EncodeToString(rec.Digest[:]) != version.Digest {
		return contract.ErrStale
	}
	return v.Copy(key, dst)
}

type logPosition struct {
	Ref    contract.AttemptRef
	Stream string
	Offset int64
}

// Validate the complete batch in the private generation. A conflict, even
// on the last entry, discards all earlier appends along with their cursors.
func (a *adminCommand) appendLogs(v *paged.View, t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	batch := a.value.(contract.LogBatch)
	// The successor's first, incomplete round already owns the binding,
	// even though it cannot rebind the predecessor's grants yet.
	if c.Phase == 1 {
		key, err := store.PagedData(v, store.Machines, batch.Machine)
		if errors.Is(err, paged.ErrMissing) {
			return false, contract.ErrStale
		}
		if err != nil {
			return false, err
		}
		match, done, err := v.MatchStrings(key, &c.Scan, [2]string{"id", batch.Machine}, [2]string{"session", batch.Session})
		if err != nil || !done {
			return false, err
		}
		if match != 3 {
			return false, contract.ErrStale
		}
		c.Phase++
		return false, nil
	}
	if c.Ordinal >= uint64(len(batch.Chunks)) {
		return true, nil
	}
	entry := batch.Chunks[c.Ordinal]
	span := entry.Span
	id := store.AttemptID(entry.Ref)
	grant, found, err := readCustodyAttempt(v, entry.Ref)
	if err != nil {
		return false, err
	}
	if !found || grant.Unsent || !grant.Live() || grant.Machine != batch.Machine || grant.Session != batch.Session {
		return false, contract.ErrStale
	}

	key := workerKey(workerLog, id+"/"+span.Stream)
	cursor := logPosition{Ref: entry.Ref, Stream: span.Stream}
	if err := readWorkerJSON(v, key, &cursor); err != nil && !errors.Is(err, paged.ErrMissing) {
		return false, err
	}
	if cursor.Ref != entry.Ref || cursor.Stream != span.Stream {
		return false, paged.ErrCorrupt
	}
	if cursor.Offset != span.Offset {
		return false, &contract.APIError{Status: 409, Code: contract.LogCursorConflict, Message: "log offset differs from committed cursor", LogOffset: &cursor.Offset}
	}
	at := time.Unix(0, f.Clock).UTC()
	log := store.LogRow{Job: entry.Ref.Job, Attempt: entry.Ref.Attempt, At: at, Text: string(span.Data)}
	if !utf8.Valid(span.Data) {
		log.Text, log.Raw = "", span.Data
	}
	if err := appendPaged(t, store.Logs, log, log.Job, f.Clock); err != nil {
		return false, err
	}
	cursor.Offset += span.Count
	c.Ordinal++
	return false, putJSON(t.Batch(), key, cursor)
}

// A round can name only an advertisement already present at its base.
// Session and ledger are part of the immutable digest. Scalars which are
// recomputed on every admission travel in the bound permit instead.
type launchRecord struct {
	Header launch.Header
	Keys   [launch.RangeCount]paged.Key
}

// Read the ranges and prior commitment during the per-grant scan. A
// machine with many starts needs no per-start reads in its admission step.
type launchBasis struct {
	CheckpointBytes uint64
	Files           [launch.RangeCount]launch.Range
	Keys            [launch.RangeCount]paged.Key
	Prior           [32]byte
}

func launchKeys(j pagedJob) [launch.RangeCount]paged.Key {
	var keys [launch.RangeCount]paged.Key
	if j.SpecRef != 0 {
		keys[launch.Shared] = paged.Key{Space: paged.Manifest, Owner: j.ManifestOwner()}
		if j.PieceNumber != 0 {
			keys[launch.Overlay] = paged.Key{Space: paged.Manifest, Owner: j.ManifestOwner(), Seq: j.PieceNumber}
		}
	}
	if j.DependencyRef != 0 {
		keys[launch.Dependency] = paged.Key{Space: paged.Dependency, Owner: j.DependencyRef}
	}
	if j.CheckpointRef != 0 && j.Checkpoint != nil {
		keys[launch.Checkpoint] = paged.Key{Space: paged.Checkpoint, Owner: j.CheckpointRef}
	}
	return keys
}

func launchRanges(v *paged.View, j pagedJob) (*launchBasis, uint64, error) {
	basis := &launchBasis{Keys: launchKeys(j)}
	var size uint64
	for i, key := range basis.Keys {
		if key.Space == 0 {
			continue
		}
		var r store.LaunchRange
		err := readWorkerJSON(v, store.LaunchRangeKey(key), &r)
		if err != nil && !errors.Is(err, paged.ErrMissing) {
			return nil, 0, err
		}
		if r.Shadowed > size || i != launch.Overlay && r.Shadowed != 0 {
			return nil, 0, paged.ErrCorrupt
		}
		basis.Files[i] = r.Range
		if i == launch.Checkpoint {
			basis.CheckpointBytes = r.FileBytes
			continue
		}
		if size != ^uint64(0) {
			size -= r.Shadowed
			size += min(r.FileBytes, ^uint64(0)-size)
		}
	}
	return basis, size, nil
}

func (s *custodyStep) authorize(c contract.Checkin, d *contract.Directive, reply *contract.CheckinReply) (bool, error) {
	if c.ControlBytes != contract.ControlBytes {
		return false, nil
	}
	l := *d.Launch
	// The registered bundle is already in the launch. Its selected
	// recipes must not expand the lock again in the immutable pin.
	if l.Extension != nil {
		if l.Variant.Environment != nil {
			r := *l.Variant.Environment
			r.Files = nil
			l.Variant.Environment = &r
		}
		l.Variant.SidecarEnvironments = slices.Clone(l.Variant.SidecarEnvironments)
		for i := range l.Variant.SidecarEnvironments {
			l.Variant.SidecarEnvironments[i].Files = nil
		}
	}
	permit := contract.LaunchPermit{PlannedOn: l.PlannedOn, StartBy: l.StartBy, Interruption: l.Interruption}
	l.PlannedOn, l.StartBy, l.Interruption = contract.PlanSample{}, nil, 0
	basis := s.advertisements[d.Ref]
	if len(l.Inputs) != 0 || basis == nil {
		return false, paged.ErrCorrupt
	}
	desc := launchRecord{Keys: basis.Keys, Header: launch.Header{Files: basis.Files, Machine: c.Machine, Session: c.Session, Ledger: c.Ledger, Generation: s.f.Generation, Launch: l}}
	version, _, err := desc.Header.Encode()
	if err != nil {
		return false, err
	}
	data, err := json.Marshal(desc)
	if err != nil {
		return false, err
	}
	same := sha256.Sum256(data) == basis.Prior
	if !same {
		if err := s.enqueueEdit(custodyEdit{Advertisement: &desc}); err != nil {
			return false, err
		}
	}
	ordinal := slices.Index(c.Staged, version)
	if !same || ordinal < 0 {
		reply.Offers = append(reply.Offers, version)
		return false, nil
	}
	permit.Digest, permit.Ordinal = version.Digest, uint32(ordinal)
	d.Launch, d.Permit = nil, &permit
	return true, nil
}

// Pin only while assembling each chunk. A blocked network writer must
// leave room for readers of a newly applied generation. Immutable range
// keys are stable across generations. Refuse a changed description rather
// than splice two versions after a grant or checkpoint changes.
func (e *executor) streamLaunch(ctx context.Context, machine, session, ledger string, version contract.LaunchVersion, offset int64, dst io.Writer) error {
	return readLaunch(func(fn func(*paged.View) error) error { return e.data.Read(ctx, fn) }, machine, session, ledger, version, offset, dst, e.returned)
}

func readLaunch(read func(func(*paged.View) error) error, machine, session, ledger string, version contract.LaunchVersion, offset int64, dst io.Writer, enforceParity bool) error {
	if offset < 0 || offset > version.Bytes {
		return launch.ErrInvalid
	}
	var desc launchRecord
	var header []byte
	key := workerKey(workerLaunch, store.AttemptID(version.Ref))
	var saved, grant paged.Record
	var policyRoot paged.Root
	var target contract.ExecutionTarget
	var unsent bool
	allows := func(v *paged.View) error {
		root := v.Root()
		if !unsent || root == policyRoot {
			return nil
		}
		l := desc.Header.Launch
		checkParity := enforceParity && !l.CheckOnly && l.Extension.NeedsProductionParity(l.Class)
		var q Queue
		if state, _ := v.Projection().(*plannerState); state != nil && state.index == root.Index {
			q.policy, q.approvals = state.policy, state.approvals
		} else {
			if err := readPolicy(v, &q); err != nil {
				return err
			}
			if checkParity {
				var err error
				q.approvals, err = readApprovals(v)
				if err != nil {
					return err
				}
			}
		}
		if checkParity && !target.ApprovedBy(productionKinds(q.approvals, l.Project, l.Class, l.Extension)) {
			return contract.ErrStale
		}
		if q.policy.MachineRestriction(l.Project, l.Class, machine) != "" {
			return contract.ErrStale
		}
		policyRoot = root
		return nil
	}
	err := read(func(v *paged.View) error {
		if _, err := store.PagedData(v, store.Jobs, version.Ref.Job); errors.Is(err, paged.ErrMissing) {
			return contract.ErrStale
		} else if err != nil {
			return err
		}
		data, err := store.PagedData(v, store.Attempts, store.AttemptID(version.Ref))
		if err != nil {
			return err
		}
		var a store.PagedAttempt
		if err := readWorkerJSON(v, data, &a); err != nil {
			return err
		}
		if a.KeptRef != 0 {
			if err := restoreAttempt(v, &a, 3); err != nil {
				return err
			}
		}
		if a.Ref != version.Ref || !a.Live() || !a.Executable() || a.Stop != nil || a.Reported ||
			a.Machine != machine || a.Session != session || !a.Unsent && a.Ledger != ledger {
			return contract.ErrStale
		}
		grant, err = v.Seek(data)
		if err != nil {
			return err
		}
		if err := readWorkerJSON(v, key, &desc); err != nil {
			return err
		}
		h := &desc.Header
		want, wire, err := h.Encode()
		if err != nil || want != version || h.Machine != machine || h.Session != session || h.Ledger != ledger {
			return contract.ErrStale
		}
		unsent, target = a.Unsent, a.Target
		if err := allows(v); err != nil {
			return err
		}
		header = wire
		saved, err = v.Seek(key)
		return err
	})
	if err != nil {
		return err
	}
	out := launchWriter{dst: dst, skip: offset}
	if _, err := out.Write(header); err != nil {
		return err
	}
	var buf bytes.Buffer
	for i, first := range desc.Keys {
		size := desc.Header.Files[i].Bytes
		if out.skip >= size {
			out.skip -= size
			out.bytes += size
			continue
		}
		start := out.bytes
		it := fileCursor{key: first}
		for out.bytes-start < size {
			buf.Reset()
			err := read(func(v *paged.View) error {
				record, err := v.Seek(key)
				if err != nil || record != saved {
					return errors.Join(err, contract.ErrStale)
				}
				current, err := v.Seek(grant.Key)
				if err != nil || current != grant {
					return errors.Join(err, contract.ErrStale)
				}
				if err := allows(v); err != nil {
					return err
				}
				for buf.Len() < paged.PageSize {
					if err := it.advance(v); err != nil {
						return err
					}
					if !it.valid {
						break
					}
					if err := launch.WriteFile(&buf, it.file.Name, it.file.Ref); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				return err
			}
			if buf.Len() == 0 || out.bytes-start+int64(buf.Len()) > size {
				return paged.ErrCorrupt
			}
			if _, err := out.Write(buf.Bytes()); err != nil {
				return err
			}
		}
	}
	if out.bytes != version.Bytes {
		return paged.ErrCorrupt
	}
	return nil
}

type launchWriter struct {
	dst         io.Writer
	skip, bytes int64
}

func (w *launchWriter) Write(p []byte) (int, error) {
	n := min(w.skip, int64(len(p)))
	w.skip -= n
	w.bytes += n
	if int(n) == len(p) {
		return len(p), nil
	}
	written, err := w.dst.Write(p[n:])
	w.bytes += int64(written)
	if written != len(p)-int(n) && err == nil {
		err = io.ErrShortWrite
	}
	return int(n) + written, err
}

func lossBinding(rec *store.Machine) [32]byte {
	raw, _ := json.Marshal([3]string{rec.ID, rec.Session, rec.Ledger})
	return sha256.Sum256(raw)
}

// Check the transport snapshot at selection and once more when enqueueing
// the verified proposal. enqueue may only hand off to the local owner. No
// log write, quorum wait or step runs under the contact lock.
func (q *Queue) admitLoss(id string, row uint64, enqueue func(command.Event) error) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.contactMu.Lock()
	defer q.contactMu.Unlock()
	m := q.machines[id]
	now := q.clock.Now()
	deadline := q.lossDeadlinesLocked(now)[id].deadline
	if m == nil || now.Before(deadline) {
		return command.ErrConflict
	}
	b := q.contacts[id]
	if b.session != m.rec.Session || b.ledger != m.rec.Ledger {
		return command.ErrConflict
	}
	return enqueue(command.Event{Op: command.LoseMachine, Ordinal: row, Revision: b.round, Cutoff: deadline.UnixNano(), Digest: lossBinding(&m.rec)})
}

func (s *custodyStep) loseMachine(d decision, event command.Event) error {
	q := d.Queue
	m := q.machines[s.machine]
	if m == nil || event.Digest != lossBinding(&m.rec) || event.Cutoff > s.f.Clock {
		return command.ErrConflict
	}
	var receipt decisionReceipt
	err := readWorkerJSON(s.v, workerKey(workerReceipt, checkinPrefix+s.machine), &receipt)
	if errors.Is(err, paged.ErrMissing) {
		var legacy store.Receipt
		if _, err := readWorkerRow(s.v, "receipts", checkinPrefix+s.machine, &legacy); err != nil {
			return err
		}
		if event.Revision != legacy.Round {
			return command.ErrConflict
		}
	} else if err != nil {
		return err
	} else if receipt.Round == nil || receipt.Round.Machine != s.machine || receipt.Round.Round != event.Revision {
		return command.ErrConflict
	}
	earliest := maxTime(q.openedAt, m.lastSeen, time.Time{}).Add(machineLossGrace)
	if event.Cutoff < earliest.UnixNano() {
		return command.ErrConflict
	}
	if err := s.markLost(m); err != nil {
		return err
	}
	return d.change(func(w *txn) error {
		for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
			a := q.attempts[id]
			if a.Machine == s.machine {
				q.tickGrant(w, a, !m.lost)
			}
		}
		return nil
	})
}

// lastEvidence is the session's last complete round in this term, which
// an incomplete round keeps for placement while its own evidence is in
// flight. A lost machine or another session starts over.
func (s *custodyStep) lastEvidence(c contract.Checkin) (*contract.Checkin, error) {
	var row placementSample
	err := readWorkerJSON(s.v, workerKey(workerSample, c.Machine), &row)
	if errors.Is(err, paged.ErrMissing) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	last := row.Report
	if row.Term != s.f.Term || row.Lost || last.Machine != c.Machine || last.Session != c.Session || last.Ledger != c.Ledger || !last.LedgerComplete {
		return nil, nil
	}
	return &last, nil
}

func (s *custodyStep) markLost(m *machine) error {
	sampleKey := workerKey(workerSample, s.machine)
	var sample placementSample
	if err := readWorkerJSON(s.v, sampleKey, &sample); err != nil && !errors.Is(err, paged.ErrMissing) {
		return err
	}
	if sample.Term != s.f.Term {
		sample = placementSample{Term: s.f.Term, Report: contract.Checkin{Machine: s.machine, Session: m.rec.Session, Ledger: m.rec.Ledger}}
	}
	sample.Lost = true
	sample.Report.Sample.MemoryStale = true
	if err := putJSON(s.tx.Batch(), sampleKey, sample); err != nil {
		return err
	}
	return nil
}

func readPolicy(v *paged.View, q *Queue) error {
	if _, err := readWorkerRow(v, store.Policies, "policy", &q.policyDoc); err != nil {
		return err
	}
	policy, err := parsePolicy([]byte(q.policyDoc.YAML))
	if err != nil {
		return err
	}
	policy.Revision = q.policyDoc.Revision
	q.policy = policy
	return nil
}

// Only recipes can occupy a builder. Walk the live sources of
// the demand reducer, skipping manifests and all registration claims.
func nextRecipeSource(v *paged.View, after paged.Key, state *plannerState, claim func(string, int)) (paged.Key, error) {
	r, err := v.Next(after)
	if err != nil {
		return after, err
	}
	if r.Space != paged.Demand || r.Owner != store.DemandJobs {
		return after, io.EOF
	}
	var src store.DemandSource
	if err := readJSON(v, r.Key, &src); err != nil {
		return after, err
	}
	if state != nil {
		entry := state.byID[src.ID]
		if entry == nil {
			return after, paged.ErrCorrupt
		}
		for _, key := range entry.staging {
			claim(key, contract.BuildTier(entry.job.Spec.ReplicaSpare, src.Class, entry.job.Priority))
		}
		return r.Key, nil
	}
	var ext *contract.Extension
	if src.Digest != "" {
		ext, err = demandExtension(v, src.Digest)
		if err != nil {
			return after, err
		}
	}
	j, err := loadWorkerJob(v, src.ID)
	if err != nil {
		return after, err
	}
	liveRecipes(j, ext, src.Class, func(key, class string) { claim(key, contract.BuildTier(j.Spec.ReplicaSpare, class, j.Priority)) })
	return r.Key, nil
}

func (b *custodyBase) bindPreparation(ctx context.Context, data *paged.Store, root paged.Root, term uint64, state *plannerState, returned bool) error {
	return data.ReadDecision(ctx, func(v *paged.View) error {
		if v.Root() != root {
			return paged.ErrBase
		}
		if state != nil {
			b.limits = state.policy.Limits
		} else {
			var q Queue
			if err := readPolicy(v, &q); err != nil {
				return err
			}
			b.limits = q.policy.Limits
		}
		var h planHistory
		err := readWorkerJSON(v, workerKey(workerPlan, b.machine), &h)
		if errors.Is(err, paged.ErrMissing) || err == nil && h.Term != term {
			return nil
		}
		if err != nil {
			return err
		}
		b.plan, b.planPolicyRevision = h.Plan, h.PolicyRevision
		if returned && (b.plan.Builds[b.machine] != nil || b.plan.Prefetch[b.machine] != "") {
			generation, err := readParityGeneration(v)
			if err != nil {
				return err
			}
			if generation != h.ParityGeneration {
				b.plan.Builds = nil
				b.plan.Prefetch = nil
			}
			b.parityGeneration = h.ParityGeneration
		}
		b.heads = b.plan.Ranked
		// A protected prefix can cross machines indirectly. Use planning's
		// pinned readiness evidence, without giving the local transaction
		// write authority over unrelated attempts.
		if len(b.plan.Ranked) > 0 {
			b.openingMachines = map[string]*machine{}
			if state != nil {
				for _, host := range state.hosts {
					clone := *host
					b.openingMachines[clone.rec.ID] = &clone
				}
			} else if err := readPlanMachines(v, b.openingMachines, term); err != nil {
				return err
			}
		}
		wanted := map[string]bool{}
		for _, build := range b.plan.Builds[b.machine] {
			if build.Replaces != "" {
				wanted[build.Recipe.Key], wanted[build.Replaces] = true, true
			}
		}
		if key := b.plan.Yields[b.machine]; key != "" {
			wanted[key] = true
		}
		if len(wanted) == 0 {
			return nil
		}
		if state != nil {
			b.buildTiers = state.tiers
			return nil
		}
		b.buildTiers = map[string]int{}
		after := paged.Key{Space: paged.Demand}
		for {
			err = v.ReadStep(func(step *paged.View) error {
				var err error
				after, err = nextRecipeSource(step, after, nil, func(key string, tier int) {
					if wanted[key] {
						recordRecipeTier(b.buildTiers, key, tier)
					}
				})
				return err
			})
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
		}
	})
}

// Recheck the surviving claims after reconciliation, including cascades.
// The private reply starts with all reported receipts marked for release.
func (a *adminCommand) releaseBuilders(v *paged.View, t *store.PagedTx, c *paged.Cursor) error {
	report := a.custodyBase.report
	key := workerKey(workerReply, report.Machine)
	var reply contract.CheckinReply
	if err := readWorkerJSON(v, key, &reply); err != nil {
		return err
	}
	before := len(reply.ReleasePreparations)
	if before != 0 {
		next, err := nextRecipeSource(v, c.After, a.control, func(key string, _ int) { delete(reply.ReleasePreparations, key) })
		if err == nil {
			c.After = next
			if len(reply.ReleasePreparations) == before {
				return nil
			}
			return putJSON(t.Batch(), key, reply)
		}
		if err != io.EOF {
			return err
		}
	}
	c.Phase, c.After = custodyFinish, paged.Key{}
	if err := budgetReply(func(k paged.Key, value any) error { return putJSON(t.Batch(), k, value) }, report, &reply, a.custodyBase); err != nil {
		return err
	}
	return putJSON(t.Batch(), key, reply)
}

// One receipt per machine survives inventory removal. Only evidence of
// reconciliation can be replayed. Actions belong to the original call.
type checkinReceipt struct {
	Ledger                    string
	Retired                   []string
	ReleaseAcks, DeletionAcks []contract.AttemptRef
}

const checkinPrefix = "checkin/"

const completePrefix = "complete/"
