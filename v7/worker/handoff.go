package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// Resolve an interrupted round under the original session before a
// successor can supersede its inventory or claim its running attempts.
type workerRounds struct {
	number         uint64
	delivery       uint64
	highest        uint64
	seal           *contract.TerminalSeal
	switching      bool
	pending        *contract.Checkin
	publishing     chan contract.WorkerVersion
	published      contract.WorkerVersion
	evidence       contract.WorkerEvidence
	staging        *stagingPublication
	sendingStaging chan *stagingPublication
	details        workerDetails
	fetching       chan workerDetails
}

type handoff struct {
	Cluster, Machine, Ledger, Session string
	Term                              uint64
	Pending                           json.RawMessage        `json:",omitempty"`
	Seal                              *contract.TerminalSeal `json:",omitempty"`
}

func (w *worker) handoffPath() string {
	return filepath.Join(w.cfg.Node.StateRoot, "handoff")
}

func (w *worker) loadHandoff() (string, error) {
	data, err := os.ReadFile(w.handoffPath())
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	var h handoff
	if err := json.Unmarshal(data, &h); err != nil {
		return "", fmt.Errorf("worker: read handoff: %w", err)
	}
	if h.Cluster != w.cfg.Cluster || h.Machine != w.cfg.Node.Host || h.Ledger == "" || h.Ledger != w.ledger || h.Session == "" {
		return "", errors.New("worker: handoff does not match cluster, machine or custody ledger")
	}
	if h.Seal != nil && (h.Seal.Term != h.Term || !h.Seal.Valid(w.cfg.SealKey, h.Cluster, h.Term)) {
		return "", errors.New("worker: invalid persisted terminal seal")
	}
	var pending *contract.Checkin
	if len(h.Pending) != 0 {
		c := new(contract.Checkin)
		if err := json.Unmarshal(h.Pending, c); err != nil {
			return "", err
		}
		c.Frozen = h.Pending
		pending = c
		if c.Machine != h.Machine || c.Ledger != h.Ledger || c.Session != h.Session || c.Round == 0 || c.Retry ||
			c.Round == 1 && c.Inventory == nil && c.Evidence == nil && !c.Incomplete || c.Round > 1 && h.Term == 0 || !c.LedgerComplete && !c.Incomplete {
			return "", errors.New("worker: invalid pending handoff")
		}
	} else if h.Term == 0 {
		return "", errors.New("worker: unconfirmed handoff")
	}
	w.rounds = workerRounds{highest: h.Term, seal: h.Seal, pending: pending}
	return h.Session, nil
}

func (w *worker) saveHandoff(session string, pending *contract.Checkin) error {
	var inventory json.RawMessage
	if pending != nil {
		inventory = pending.Frozen
		if len(inventory) == 0 {
			return errors.New("worker: missing frozen inventory")
		}
	}
	data, err := json.Marshal(handoff{
		Cluster: w.cfg.Cluster, Machine: w.cfg.Node.Host, Ledger: w.ledger,
		Session: session, Term: w.rounds.highest, Pending: inventory, Seal: w.rounds.seal,
	})
	if err != nil {
		return err
	}
	return replaceFile(w.handoffPath(), data, w.syncFile)
}

// The switch and the exact inventory still owed a receipt must survive as
// one record. A sync error also fences cluster replies in this process.
func (w *worker) acceptSeal(seal contract.TerminalSeal) error {
	if w.rounds.seal != nil || w.rounds.pending == nil || !seal.Valid(w.cfg.SealKey, w.cfg.Cluster, w.rounds.highest) {
		return errors.New("worker: invalid terminal seal")
	}
	w.invalidateDemand()
	w.rounds.highest, w.rounds.seal, w.rounds.switching = seal.Term, &seal, true
	return w.persistSwitch()
}

// followMove accepts a move and restarts into it. No launch may begin
// between the two: the next process adopts only what is on disk. A worker
// switched Off stays, because a restart would turn it On; it moves when it
// is next started.
func (w *worker) followMove(moved contract.QueueMoved) error {
	w.startMu.Lock()
	defer w.startMu.Unlock()
	if err := w.acceptMove(moved); err != nil {
		return err
	}
	w.mu.Lock()
	off := w.off
	w.mu.Unlock()
	w.reexec, w.upgraded = !off, !off
	return nil
}

// acceptMove leaves the ended cluster for the queue that continues it. The
// pinned record is the switch: a crash before it is replaced repeats the
// round, and one after it starts standalone from the session file. The
// restart then adopts the running attempts, as an upgrade does.
func (w *worker) acceptMove(moved contract.QueueMoved) error {
	pending := w.rounds.pending
	if pending == nil || !moved.Valid(w.cfg.SealKey, w.cfg.Cluster, w.rounds.highest) {
		return errors.New("worker: invalid queue move")
	}
	session := pending.Session
	switch moved.Session {
	case "", pending.Session: // a forgotten machine introduces itself again
	case pending.PreviousSession: // the last round never committed
		session = pending.PreviousSession
	default:
		return errors.New("worker: queue holds another session for this machine")
	}
	root := w.cfg.Node.StateRoot
	if err := replaceFile(sessionPath(root), []byte(session), w.syncFile); err != nil {
		return err
	}
	return pinQueue(root, pinnedQueue{QueueCluster: contract.QueueCluster{Cluster: w.cfg.Cluster, SealKey: w.cfg.SealKey}, Moved: &moved.QueueMove})
}

func (w *worker) persistSwitch() error {
	pending := w.rounds.pending
	if err := w.saveHandoff(pending.Session, pending); err != nil {
		return err
	}
	w.rounds.switching = false
	return nil
}

func (w *worker) initLedger(dir string) (string, error) {
	var predecessor string
	if w.cfg.Cluster != "" {
		var err error
		if predecessor, err = w.loadHandoff(); err != nil {
			return "", err
		}
		if err := localfs.SyncParent(dir); err != nil {
			return "", err
		}
	} else {
		// A move ends the rounds this recorded.
		if err := os.Remove(w.handoffPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if w.ledger != "" {
			return "", nil
		}
	}
	if w.ledger == "" {
		w.ledger = w.session
	}
	// Also persist a ledger inherited from a standalone installation.
	return predecessor, replaceFile(filepath.Join(dir, ledgerName), []byte(w.ledger), w.syncFile)
}

func (w *worker) nextCheckin(ctx context.Context) (contract.Checkin, error) {
	var c contract.Checkin
	if w.rounds.pending == nil {
		c = w.checkin()
	}
	c.LedgerComplete = w.ledgerComplete()
	if !c.LedgerComplete {
		w.setLaunchReady(false)
		if w.cfg.Cluster != "" {
			return contract.Checkin{}, errors.New("worker: custody ledger unavailable")
		}
	}
	if w.rounds.switching {
		if err := w.persistSwitch(); err != nil {
			return contract.Checkin{}, err
		}
	}
	if w.rounds.pending != nil {
		retry := *w.rounds.pending
		retry.Retry = true
		return retry, nil
	}
	if c.LedgerComplete && len(w.legacyReleases) > 0 {
		probe, cancel := context.WithTimeout(ctx, w.currentPeriod())
		c.LegacyReleases = w.verifiedLegacyReleases(probe)
		cancel()
	}
	if w.cfg.Cluster == "" {
		return c, nil
	}
	if w.cfg.FetchLaunch != nil {
		c.ControlBytes = contract.ControlBytes
		c.Staged = w.stagedVersions()
	}
	c.Round = w.rounds.number + 1
	c.Demand = w.demandProof()
	// Freeze nested sample and attempt data for a byte-identical retry.
	data, err := w.freezeInventory(&c)
	if err != nil {
		return contract.Checkin{}, err
	}
	var frozen contract.Checkin
	if err := json.Unmarshal(data, &frozen); err != nil {
		return contract.Checkin{}, err
	}
	frozen.PreparationLog = c.PreparationLog // immutable, acknowledged by pointer
	frozen.Frozen = data
	if err := w.saveHandoff(c.Session, &frozen); err != nil {
		return contract.Checkin{}, err
	}
	w.rounds.pending = &frozen
	w.rounds.number = c.Round
	return frozen, nil
}

// Publish the bulky evidence independently. A change during transfer
// invalidates the old version, even if it was committed successfully.
// Every round still takes a new resource sample.
func (w *worker) freezeInventory(c *contract.Checkin) ([]byte, error) {
	const budget = contract.ControlBytes - contract.ControlFraming - len(`,"retry":true`)
	var root *contract.WorkerVersion
	if cache, ok := w.cfg.Envs.(stagingCache); ok && w.cfg.PublishEvidence != nil {
		ready := w.stagingInventory(cache)
		if ready == nil {
			c.DetachEvidence()
			c.BuildTimes, c.Progress, c.Staged = nil, nil, nil
			c.Incomplete, c.LedgerComplete = true, false
		} else if ready.root.Bytes == 0 {
			c.BuildStaging = map[string]uint64{}
		} else {
			root = &ready.root
		}
	}
	raw, err := json.Marshal(c)
	if c.Incomplete && len(raw) > budget {
		return nil, errors.New("worker: control sample exceeds negotiated size")
	}
	if err != nil || len(raw) <= budget && root == nil {
		return raw, err
	}
	if w.cfg.PublishEvidence == nil {
		return nil, errors.New("worker: queue lacks inventory transfer")
	}
	bulk := c.DetachEvidence()
	bulk.StagingRoot = root
	body, err := json.Marshal(bulk)
	if err != nil {
		return nil, err
	}
	version := contract.VersionOf(body)
	rounds := &w.rounds
	select {
	case rounds.published = <-rounds.publishing:
		rounds.publishing = nil
	default:
	}
	if rounds.published == version {
		c.Evidence = &version
		rounds.evidence = bulk
	} else {
		// The sample stays current: only the evidence is in flight.
		c.Incomplete, c.LedgerComplete = true, false
		c.BuildTimes, c.Progress = nil, nil
		c.Staged = nil
		if rounds.publishing == nil {
			done := make(chan contract.WorkerVersion, 1)
			rounds.publishing = done
			w.wg.Go(func() {
				saved, err := w.cfg.PublishEvidence(w.ctx, body)
				if err != nil || saved != version {
					saved = contract.WorkerVersion{}
				}
				done <- saved
				w.poke()
			})
		}
	}
	raw, err = json.Marshal(c)
	if len(raw) > budget {
		return nil, errors.New("worker: control sample exceeds negotiated size")
	}
	return raw, err
}

// Confirm the successor before exposing any directives. If a previous
// process died mid-handoff, resolve its exact last round (committed or
// not) and take a fresh inventory under this process's own session.
func (w *worker) confirmRound(c contract.Checkin, reply contract.CheckinReply) error {
	pending := w.rounds.pending
	if pending == nil || pending.Round != c.Round || pending.Machine != c.Machine ||
		pending.Session != c.Session || pending.Ledger != c.Ledger || !bytes.Equal(pending.Frozen, c.Frozen) {
		return errors.New("worker: reply for a superseded check-in")
	}
	b := reply.Binding
	var generation string
	if seal := w.rounds.seal; seal != nil {
		generation = seal.Generation
		if b == nil || b.Term != seal.Term {
			return errors.New("worker: wrong sealed term")
		}
	}
	if b == nil || b.Generation != generation || b.Cluster != w.cfg.Cluster || b.Machine != c.Machine || b.Ledger != c.Ledger ||
		b.Session != c.Session || b.Round != c.Round || b.Term == 0 || b.Term < w.rounds.highest || !reply.CustodyProofs {
		return errors.New("worker: invalid replicated check-in reply")
	}
	if b.Term != w.rounds.highest {
		w.invalidateDemand()
	}
	w.rounds.highest = b.Term
	if !w.ledgerComplete() {
		w.setLaunchReady(false)
		return errors.New("worker: custody ledger changed during check-in")
	}
	if err := w.saveHandoff(c.Session, nil); err != nil {
		return err
	}
	w.rounds.pending = nil
	w.mu.Lock()
	w.saved = c.Session == w.session
	w.mu.Unlock()
	return nil
}

type workerDetails struct {
	version contract.WorkerVersion
	data    contract.WorkerDetails
}

func (w *worker) resolveDetails(reply *contract.CheckinReply) bool {
	if reply.Details == nil {
		return true
	}
	version := *reply.Details
	if w.cfg.FetchDetails == nil || version.Bytes <= 0 || version.Bytes > contract.WorkerEvidenceLimit {
		return false
	}
	r := &w.rounds
	select {
	case r.details = <-r.fetching:
		r.fetching = nil
	default:
	}
	if r.details.version == version {
		d := r.details.data
		if d.Machine != w.cfg.Node.Host || d.Session != w.session || d.Ledger != w.ledger {
			return false
		}
		reply.ReleasePreparations = d.ReleasePreparations
		reply.DiskNeed, reply.Recipe = d.DiskNeed, d.Recipe
		reply.Tools = append(reply.Tools, d.Tools...)
		return true
	}
	if r.fetching == nil {
		done := make(chan workerDetails, 1)
		r.fetching = done
		w.wg.Go(func() {
			var data bytes.Buffer
			var d workerDetails
			dst := limitedWriter{dst: &data, left: version.Bytes}
			if err := w.cfg.FetchDetails(w.ctx, version, &dst); err == nil && contract.VersionOf(data.Bytes()) == version &&
				json.Unmarshal(data.Bytes(), &d.data) == nil {
				d.version = version
			}
			done <- d
			w.poke()
		})
	}
	return false
}

type stagingCache interface {
	StagingRevision() [3]uint64
	StagingSnapshot() (map[string]uint64, error)
}

type stagingPublication struct {
	revision [3]uint64
	root     contract.WorkerVersion
	pages    map[contract.WorkerVersion]bool
}

// The cache scan, encoding and all uploads happen off the heartbeat.
// A change during the transfer invalidates that version before use.
func (w *worker) stagingInventory(cache stagingCache) *stagingPublication {
	r := &w.rounds
	select {
	case r.staging = <-r.sendingStaging:
		r.sendingStaging = nil
	default:
	}
	revision := cache.StagingRevision()
	if r.staging != nil && revision == r.staging.revision {
		return r.staging
	}
	if r.sendingStaging != nil {
		return nil
	}
	done := make(chan *stagingPublication, 1)
	r.sendingStaging = done
	previous := r.staging
	w.wg.Go(func() {
		result := &stagingPublication{revision: revision}
		sizes, err := cache.StagingSnapshot()
		if err != nil {
			result = nil
		} else if len(sizes) != 0 {
			result.pages = map[contract.WorkerVersion]bool{}
			root, err := contract.PublishStaging(sizes, func(raw []byte) (contract.WorkerVersion, error) {
				if err := w.ctx.Err(); err != nil {
					return contract.WorkerVersion{}, err
				}
				version := contract.VersionOf(raw)
				result.pages[version] = true
				if previous != nil && previous.pages[version] {
					return version, nil
				}
				return w.cfg.PublishEvidence(w.ctx, raw)
			})
			if err != nil {
				result = nil
			} else {
				result.root = root
			}
		}
		done <- result
		w.poke()
	})
	return nil
}

// pinnedQueue is the replicated queue this machine follows, or followed
// until it moved.
type pinnedQueue struct {
	contract.QueueCluster
	Moved *contract.QueueMove `json:"moved,omitempty"`
}

func readPinned(root string) (*pinnedQueue, error) {
	raw, err := os.ReadFile(filepath.Join(root, "queue-cluster.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var pinned pinnedQueue
	if err := json.Unmarshal(raw, &pinned); err != nil {
		return nil, err
	}
	if !pinned.Valid() {
		return nil, errors.New("worker: invalid pinned queue cluster")
	}
	return &pinned, nil
}

func pinQueue(root string, pinned pinnedQueue) error {
	raw, err := json.Marshal(pinned)
	if err != nil {
		return err
	}
	return replaceFile(filepath.Join(root, "queue-cluster.json"), raw, (*os.File).Sync)
}

// PinnedCluster is the replicated queue to follow, nil for a standalone one.
func PinnedCluster(root string) (*contract.QueueCluster, error) {
	pinned, err := readPinned(root)
	if err != nil || pinned == nil || pinned.Moved != nil {
		return nil, err
	}
	return &pinned.QueueCluster, nil
}

// MovedTo is the queue this machine moved to, "" if it never moved.
func MovedTo(root string) (string, error) {
	pinned, err := readPinned(root)
	if err != nil || pinned == nil || pinned.Moved == nil {
		return "", err
	}
	return pinned.Moved.Queue, nil
}

func (w *worker) pinCluster(ctx context.Context) error {
	queue, ok := w.cfg.API.(interface {
		QueueCluster(context.Context) (contract.QueueCluster, error)
	})
	if !ok {
		return errors.New("worker: missing queue discovery transport")
	}
	ctx, cancel := context.WithTimeout(ctx, w.currentPeriod())
	defer cancel()
	profile, err := queue.QueueCluster(ctx)
	if err != nil {
		return err
	}
	if !profile.Valid() {
		return errors.New("worker: invalid cluster announcement")
	}
	root := w.cfg.Node.StateRoot
	pinned, err := readPinned(root)
	if err != nil {
		return err
	}
	if pinned != nil {
		if pinned.Moved != nil {
			return errors.New("worker: this machine moved to queue " + pinned.Moved.Queue)
		}
		if pinned.Cluster != profile.Cluster || !bytes.Equal(pinned.SealKey, profile.SealKey) {
			return errors.New("worker: queue identity changed")
		}
		return nil
	}
	return pinQueue(root, pinnedQueue{QueueCluster: profile})
}
