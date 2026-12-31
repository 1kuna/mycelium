package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dustin/go-humanize"

	"mycelium/v7/confine"
	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// Publisher runs beside one resumable attempt: it restores the newest
// accepted generation before launch, publishes each newer generation the
// job writes, and publishes the final one after the process exits. Each
// step works on its own: an attempt adopted after it exited publishes its
// final save without Run.
type Publisher interface {
	// Restore makes the attempt's checkpoint folder hold l.Resume,
	// verified, with its marker and acknowledgement, before launch.
	Restore(ctx context.Context, l contract.Launch) error
	Run(ctx context.Context) error
	Final(ctx context.Context) error // after exit: publish the newest generation
}

// The worker notices a new generation within one poll. Save intervals are
// minutes (the helper's Young's rule over measured save time and the host's
// interruption rate), so a one-second look at one marker's metadata costs
// nothing and adds at most a second to what a sudden loss can lose.
const markerPoll = time.Second

// markerLimit is the checkpoint contract's bound on generation.json.
const markerLimit = 1 << 20

type publisher struct {
	t                contract.Transfer
	api              contract.WorkerAPI
	machine, session string
	dir              string
	ref              contract.AttemptRef
	poll             time.Duration

	mu            sync.Mutex                // one publication at a time: Run's and Final's
	accepted      int64                     // newest generation the queue accepted
	acceptedFiles contract.FileManifest     // paths to that generation after exit
	unrecorded    []byte                    // accepted's record while the disk can't take it; written on a later poll
	holds         map[contract.FileRef]bool // accepted's files, which the queue has
	pruneBefore   int64                     // durable local acknowledgement; retry incomplete retirement
	refused       int64                     // newest generation found invalid; never retried
	seen          os.FileInfo
	missingFile   string // a running save waits here before sending anything else

	kept               int64             // newest save confirmed kept, or -1 after adoption without confirmation
	unconfirmedThrough int64             // a newer save may have been kept if this is greater than kept
	pending            *checkpointUpload // current upload, across retries of the same marker
	abandoned          *checkpointUpload // pending at exit, replaced by the final save
}

type checkpointUpload struct {
	generation  int64
	marker      contract.FileRef
	files       contract.FileManifest
	confirmed   map[contract.FileRef]bool
	unconfirmed bool // a previous worker or a request without a reply may have saved it
}

// CheckpointNotices reports saves still outstanding after final publication.
// Count only complete files the transfer confirmed. The contents may still
// be unreferenced in the store, and a partial blob cannot restore a file.
func (p *publisher) CheckpointNotices() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.abandoned == nil && p.pending == nil {
		return nil
	}
	uncertain := p.unconfirmedThrough > p.kept
	var kept string
	switch {
	case p.kept < 0:
		kept = "The worker could not confirm which save was kept."
	case uncertain && p.kept == 0:
		kept = "No earlier save was confirmed kept."
	case uncertain:
		kept = fmt.Sprintf("Save %d was the last save confirmed kept.", p.kept)
	case p.kept == 0:
		kept = "No complete save was kept."
	default:
		kept = fmt.Sprintf("Save %d was kept.", p.kept)
	}

	var notices []string
	for _, upload := range []*checkpointUpload{p.abandoned, p.pending} {
		if upload == nil {
			continue
		}
		var stored int
		var total, confirmed uint64
		for _, ref := range upload.files {
			total = contract.AddBytes(total, uint64(ref.SizeBytes))
			if upload.confirmed[ref] {
				stored++
				confirmed = contract.AddBytes(confirmed, uint64(ref.SizeBytes))
			}
		}
		// If only the reply was missing and the queue has since kept a
		// newer save, the older upload is no longer worth calling out.
		if upload.unconfirmed && stored == len(upload.files) && p.kept > upload.generation {
			continue
		}
		progress := fmt.Sprintf("%d of %d files, %s of %s confirmed stored", stored, len(upload.files),
			humanize.Bytes(confirmed), humanize.Bytes(total))
		var notice string
		switch {
		case upload.confirmed == nil:
			notice = fmt.Sprintf("After a worker restart, Mycelium could not verify whether save %d was kept or how much reached storage.", upload.generation)
		case upload.unconfirmed:
			notice = fmt.Sprintf("The worker could not confirm whether save %d was kept (%s).", upload.generation, progress)
		case upload == p.abandoned:
			notice = fmt.Sprintf("Save %d was not kept. The job ended before its upload finished (%s).", upload.generation, progress)
		default:
			notice = fmt.Sprintf("Save %d was not kept. The worker could not finish saving it after the job ended (%s).", upload.generation, progress)
		}
		notices = append(notices, notice+" "+kept)
	}
	return notices
}

// NewPublisher returns the publisher for attempt ref's checkpoint folder
// dir, publishing to api as this machine session.
func NewPublisher(t contract.Transfer, api contract.WorkerAPI, machine, session, dir string, ref contract.AttemptRef) Publisher {
	return &publisher{t: t, api: api, machine: machine, session: session, dir: dir, ref: ref, poll: markerPoll, kept: -1}
}

// marker is generation.json.
type marker struct {
	Protocol string `json:"protocol"`
	Body     struct {
		Generation  int64                       `json:"generation"`
		SaveSeconds float64                     `json:"save_seconds"`
		Shown       int64                       `json:"shown,omitempty"`
		Needs       []string                    `json:"needs,omitempty"`
		Files       map[string]contract.FileRef `json:"files"`
	} `json:"myce_checkpoint"`
}

// accepted is .myce-accepted.json, which the helper reads.
type acceptedRecord struct {
	Protocol   string           `json:"protocol"`
	Generation int64            `json:"generation"`
	Marker     contract.FileRef `json:"marker"`
}

// The job reads these worker-owned markers through its private attempt gate.
const checkpointStatusMode = 0644

// parseMarker checks the newest generation's marker bytes: at most 1 MiB,
// the files protocol, a positive generation, and every file a clean path
// under generation-N/. Names ending .tmp never count.
func parseMarker(data []byte) (marker, error) {
	var m marker
	if len(data) > markerLimit || json.Unmarshal(data, &m) != nil || m.Protocol != contract.CheckpointProtocolFiles ||
		m.Body.Generation <= 0 {
		return m, errInvalidGeneration
	}
	prefix := contract.CheckpointGenerationDir + strconv.FormatInt(m.Body.Generation, 10) + "/"
	for name, ref := range m.Body.Files {
		if strings.HasSuffix(name, ".tmp") {
			delete(m.Body.Files, name)
			continue
		}
		if !strings.HasPrefix(name, prefix) || !cleanName(name) || !validRef(ref) {
			return m, errInvalidGeneration
		}
	}
	if len(m.Body.Files) == 0 {
		return m, errInvalidGeneration
	}
	return m, nil
}

var errInvalidGeneration = contract.ErrCheckpointInvalid

// broken: an error that proves the generation can never be published, as
// opposed to a local read the next try may pass.
func broken(err error) bool {
	return errors.Is(err, errInvalidGeneration) || errors.Is(err, confine.ErrNotRegular)
}

// Run publishes each newer generation until ctx ends or the queue says the
// attempt is no longer current (contract.ErrStale), which it returns.
func (p *publisher) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		if err := p.publish(ctx, false); errors.Is(err, contract.ErrStale) {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(p.poll):
		}
	}
	return nil
}

// Final publishes the newest generation once more after the process exited:
// a save made on SIGTERM is published here. It returns nil once the newest
// generation is accepted (or there is none), contract.ErrCheckpointInvalid
// when it can never be, and any other error when a later try may succeed;
// the generation then stays on disk.
func (p *publisher) Final(ctx context.Context) error {
	p.mu.Lock()
	p.seen = nil
	p.mu.Unlock()
	return p.publish(ctx, true)
}

// Retain moves accepted files into the ordinary cache before the attempt is
// removed. The caller has reaped the tree and checked the worker-data policy.
func (p *publisher) Retain(ctx context.Context) {
	cached, ok := p.t.(cachedTransfer)
	if !ok || runtime.GOOS == "windows" {
		return
	}
	volume, err := localfs.Volume(p.dir)
	if cacheVolume, cacheErr := localfs.Volume(cached.s.root); err != nil || cacheErr != nil || volume != cacheVolume {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for name, ref := range p.acceptedFiles {
		cached.s.retainCheckpoint(ctx, p.dir, name, ref, os.Geteuid())
	}
}

// publish sends the newest generation if it is newer than the accepted one.
// Every file is opened beneath the checkpoint folder through package
// confine and uploaded from that handle, so a symlink the job plants never
// sends a file from outside it. While the job runs, publish first names the
// generation in .myce-sending.json (the helper keeps that generation); it
// uploads every file and the marker, asks the queue to accept the
// generation for this attempt, and then writes .myce-accepted.json and
// retires older generations. After exit (final) no helper is left to
// retire anything, so the final save is sent without writing a file on a
// disk the save itself may have filled. A generation newer than the
// accepted one is never deleted.
func (p *publisher) publish(ctx context.Context, final bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recordAccepted() // what an earlier poll had no room for
	mf, err := confine.Open(p.dir, contract.CheckpointMarker)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil // no save yet
	case errors.Is(err, confine.ErrNotRegular):
		return errInvalidGeneration
	case err != nil:
		return err
	}
	defer mf.Close()
	info, err := mf.Stat()
	if err != nil {
		return err
	}
	if p.seen != nil && os.SameFile(info, p.seen) && info.ModTime().Equal(p.seen.ModTime()) && info.Size() == p.seen.Size() {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(mf, markerLimit+1))
	if err != nil {
		return err
	}
	m, err := parseMarker(data)
	gen := m.Body.Generation
	if err != nil || gen <= p.accepted || gen <= p.refused {
		p.seen = info
		if err == nil && gen > p.accepted {
			err = errInvalidGeneration // found invalid before
		}
		return err
	}
	if _, waiting := m.Body.Files[p.missingFile]; waiting && !final {
		f, err := confine.Open(p.dir, p.missingFile)
		if errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err == nil {
			f.Close()
		}
	}
	p.missingFile = ""
	want := contract.FileRef{SHA256: sha256Hex(data), SizeBytes: int64(len(data))}
	if p.pending == nil || p.pending.marker != want {
		if final && p.pending == nil && p.kept < 0 {
			p.abandoned = p.interruptedUpload(gen)
		}
		// A replacement picked up by Run is routine. Only the handoff
		// to Final can leave a still-pending older upload worth reporting.
		if final && p.pending != nil && p.pending.generation < gen {
			p.abandoned = p.pending
		}
		unconfirmed := p.kept < 0 || p.pending != nil && p.pending.generation == gen && p.pending.unconfirmed
		p.pending = &checkpointUpload{generation: gen, marker: want, files: m.Body.Files,
			confirmed: make(map[contract.FileRef]bool), unconfirmed: unconfirmed}
	}
	if !final {
		if err := writeAtomicMode(filepath.Join(p.dir, contract.CheckpointSending), data, checkpointStatusMode); err != nil {
			return err
		}
	}
	if contract.ProgramCheckpoint(gen, m.Body.Files) {
		sending := []contract.FileRef{want}
		for _, r := range m.Body.Files {
			if !p.holds[r] {
				sending = append(sending, r)
			}
		}
		if _, err := p.api.PublishCheckpoint(ctx, contract.CheckpointPublication{Ref: p.ref, Machine: p.machine, Session: p.session,
			Checkpoint: contract.FileCheckpoint{Generation: gen}, Sending: sending}); err != nil {
			return err
		}
	}
	markerRef, err := p.t.Put(ctx, mf)
	if err != nil {
		return err
	}
	if markerRef != want {
		return errors.New("the checkpoint marker changed while it was read") // rewritten in place: read it again
	}
	for name, want := range m.Body.Files {
		if p.holds[want] {
			p.pending.confirmed[want] = true
			continue
		}
		got, err := p.put(ctx, name)
		if err == nil && got != want {
			err = errInvalidGeneration
		}
		missing := errors.Is(err, os.ErrNotExist)
		// Once the process exits it cannot finish this save. A planned
		// stop must be able to resume from the last accepted generation.
		if broken(err) || final && missing {
			p.refused, p.seen = gen, info
			return errInvalidGeneration
		}
		if err != nil {
			if missing {
				p.missingFile = name
			}
			return err
		}
		p.pending.confirmed[want] = true
	}
	ack, err := p.api.PublishCheckpoint(ctx, contract.CheckpointPublication{
		Ref: p.ref, Machine: p.machine, Session: p.session, SaveSeconds: m.Body.SaveSeconds, Marker: markerRef,
		Checkpoint: contract.FileCheckpoint{Generation: gen, Files: m.Body.Files, Needs: m.Body.Needs},
	})
	if err != nil || !ack.Accepted && ack.Generation < gen {
		p.holds = nil // it may have lost one: the next try sends them all
	}
	if err != nil {
		p.pending.unconfirmed = true
		p.unconfirmedThrough = max(p.unconfirmedThrough, gen)
		return err
	}
	p.pending.unconfirmed = false
	if !ack.Accepted && ack.Generation == gen {
		// The queue can also return this reply when it withdraws a form.
		p.unconfirmedThrough = max(p.unconfirmedThrough, gen)
	} else {
		p.kept, p.unconfirmedThrough = ack.Generation, 0
	}
	if !ack.Accepted && ack.Generation < gen {
		return errors.New("the queue did not accept the checkpoint")
	}
	// The queue holds the save, so it is never sent again. A disk too full
	// for the record keeps only a running helper waiting: the next poll
	// writes it, and after exit nobody needs it.
	p.seen = info
	p.acceptedFiles = nil
	if ack.Accepted {
		p.acceptedFiles = m.Body.Files
	}
	p.acknowledge(gen, markerRef, m.Body.Files)
	p.pending = nil
	return nil
}

// interruptedUpload recognizes an older save in a folder adopted after
// exit. The sending record identifies it, but cannot prove any upload or
// rule out an acceptance whose acknowledgement did not reach the disk.
func (p *publisher) interruptedUpload(finalGeneration int64) *checkpointUpload {
	raw, err := p.checkpointRecord(contract.CheckpointSending)
	if err != nil {
		return nil
	}
	sending, err := parseMarker(raw)
	gen := sending.Body.Generation
	if err != nil || gen >= finalGeneration {
		return nil
	}
	raw, err = p.checkpointRecord(contract.CheckpointAccepted)
	if !errors.Is(err, os.ErrNotExist) {
		var ack acceptedRecord
		if err != nil || len(raw) > markerLimit || json.Unmarshal(raw, &ack) != nil ||
			ack.Protocol != contract.CheckpointProtocolFiles || ack.Generation <= 0 || ack.Generation >= gen {
			return nil
		}
	}
	p.unconfirmedThrough = max(p.unconfirmedThrough, gen)
	return &checkpointUpload{generation: gen, files: sending.Body.Files, unconfirmed: true}
}

func (p *publisher) checkpointRecord(name string) ([]byte, error) {
	f, err := confine.Open(p.dir, name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, markerLimit+1))
}

// put uploads the checkpoint file name, opened beneath the folder.
func (p *publisher) put(ctx context.Context, name string) (contract.FileRef, error) {
	f, err := confine.Open(p.dir, name)
	if err != nil {
		return contract.FileRef{}, err
	}
	defer f.Close()
	return p.t.Put(ctx, f)
}

// acknowledge takes generation gen as accepted, whether or not the disk has
// room for its record.
func (p *publisher) acknowledge(gen int64, markerRef contract.FileRef, files contract.FileManifest) error {
	p.holds = map[contract.FileRef]bool{}
	for _, ref := range files {
		p.holds[ref] = true
	}
	p.accepted, p.unrecorded = gen, acceptedMarker(gen, markerRef)
	return p.recordAccepted()
}

// recordAccepted writes the accepted generation's record if it is still
// owed, and only then retires the generations below it.
func (p *publisher) recordAccepted() error {
	if p.unrecorded != nil {
		if err := writeAtomicMode(filepath.Join(p.dir, contract.CheckpointAccepted), p.unrecorded, checkpointStatusMode); err != nil {
			return err
		}
		p.unrecorded, p.pruneBefore = nil, p.accepted
	}
	p.retireSuperseded()
	return nil
}

func (p *publisher) retireSuperseded() {
	if p.pruneBefore == 0 {
		return
	}
	entries, err := os.ReadDir(p.dir)
	if err != nil {
		return
	}
	done := true
	for _, e := range entries {
		n, ok := generationNumber(e.Name())
		if ok && e.IsDir() && n < p.pruneBefore {
			if err := os.RemoveAll(filepath.Join(p.dir, e.Name())); err != nil {
				done = false
			}
		}
	}
	if done {
		p.pruneBefore = 0
	}
}

// generationNumber parses "generation-N" exactly.
func generationNumber(name string) (int64, bool) {
	digits, ok := strings.CutPrefix(name, contract.CheckpointGenerationDir)
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != digits {
		return 0, false
	}
	return n, true
}

// RestoreDiskBytes budgets the generation's files and both atomic markers.
func RestoreDiskBytes(dir string, l contract.Launch) (uint64, error) {
	if l.Resume == nil {
		return 0, nil
	}
	budget, err := localfs.NewWriteBudget(dir)
	if err != nil {
		return 0, err
	}
	for name, ref := range l.Resume.Files {
		if err := budget.Add(name, uint64(max(ref.SizeBytes, 0))); err != nil {
			return 0, err
		}
	}
	data, ref := restoreMarker(l)
	if err := budget.Add(contract.CheckpointMarker, uint64(len(data))); err != nil {
		return 0, err
	}
	if err := budget.Add(contract.CheckpointAccepted, uint64(len(acceptedMarker(l.Resume.Generation, ref)))); err != nil {
		return 0, err
	}
	return budget.Bytes, nil
}

func restoreMarker(l contract.Launch) ([]byte, contract.FileRef) {
	var m marker
	m.Protocol = contract.CheckpointProtocolFiles
	m.Body.Generation, m.Body.Files, m.Body.SaveSeconds, m.Body.Shown = l.Resume.Generation, l.Resume.Files, l.SaveTime.Seconds(), l.Resume.Shown
	data, _ := json.Marshal(m)
	return data, contract.FileRef{SHA256: sha256Hex(data), SizeBytes: int64(len(data))}
}

func acceptedMarker(generation int64, ref contract.FileRef) []byte {
	data, _ := json.Marshal(acceptedRecord{Protocol: contract.CheckpointProtocolFiles, Generation: generation, Marker: ref})
	return data
}

// Restore places l.Resume in dir. Files already present with matching bytes
// stay; the rest come from the queue, verified. The marker is rewritten from
// the accepted record (the queue keeps the files, not the marker's bytes),
// with the measured save time, and acknowledged. A save the queue no longer
// has fails with checkpoint_floor_missing.
func (p *publisher) Restore(ctx context.Context, l contract.Launch) error {
	dir := p.dir
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if l.Resume == nil {
		p.kept = 0
		return nil
	}
	cp := *l.Resume
	names, err := namesFor(l.Variant.Target, filepath.Dir(dir))
	if err != nil {
		return err
	}
	defer names.Close()
	if err := names.manifest(cp.Files); err != nil {
		return err
	}
	prefix := contract.CheckpointGenerationDir + strconv.FormatInt(cp.Generation, 10) + "/"
	var findings []error
	for _, name := range slices.Sorted(maps.Keys(cp.Files)) {
		ref := cp.Files[name]
		subject := fmt.Sprintf("checkpoint generation %d, file %q (%s)", cp.Generation, name, ref.SHA256)
		if !strings.HasPrefix(name, prefix) || !cleanName(name) || !validRef(ref) {
			findings = append(findings, nameInput(subject, fail("checkpoint_restore", "invalid", "checkpoint_floor_missing", errInvalidGeneration)))
			continue
		}
		dest := filepath.Join(dir, filepath.FromSlash(name))
		if f, err := confine.Open(dir, name); err == nil {
			got, err := hashReader(f)
			f.Close()
			if err == nil && got == ref {
				continue
			}
		}
		get := p.t.Get
		if cached, ok := p.t.(cachedTransfer); ok && !l.NoRetainedData && l.WorkerData != contract.WorkerDataEphemeral {
			get = cached.place
		}
		if err := get(ctx, ref, dest); err != nil {
			var api *contract.APIError
			if errors.As(err, &api) && (api.Status == 404 || api.Status == 410) || errors.Is(err, ErrIntegrity) {
				err = nameInput(subject, fail("checkpoint_restore", "not_found", "checkpoint_floor_missing", err))
			}
			findings = append(findings, err)
		}
	}
	if len(findings) > 0 {
		return errors.Join(findings...)
	}
	data, markerRef := restoreMarker(l)
	if err := writeAtomic(filepath.Join(dir, contract.CheckpointMarker), data); err != nil {
		return err
	}
	p.acceptedFiles = cp.Files
	p.kept = cp.Generation
	return p.acknowledge(cp.Generation, markerRef, cp.Files)
}
