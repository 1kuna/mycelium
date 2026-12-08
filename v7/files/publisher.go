package files

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
)

// Publisher runs beside one resumable attempt: it restores the newest
// accepted generation before launch, publishes each newer generation the
// job writes, and publishes the final one after the process exits.
type Publisher interface {
	// Restore makes dir the attempt's checkpoint folder holding l.Resume,
	// verified, with its marker and acknowledgement, before launch.
	Restore(ctx context.Context, dir string, l contract.Launch) error
	Run(ctx context.Context, dir string, ref contract.AttemptRef, api contract.WorkerAPI) error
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
	machine, session string
	poll             time.Duration

	mu       sync.Mutex // one publication at a time: Run's and Final's
	dir      string
	ref      contract.AttemptRef
	api      contract.WorkerAPI
	accepted int64 // newest generation the queue accepted
	refused  int64 // newest generation found invalid; never retried
	seen     os.FileInfo
}

// NewPublisher returns the publisher for one attempt on this machine session.
func NewPublisher(t contract.Transfer, machine, session string) Publisher {
	return &publisher{t: t, machine: machine, session: session, poll: markerPoll}
}

// marker is generation.json.
type marker struct {
	Protocol string `json:"protocol"`
	Body     struct {
		Generation  int64                       `json:"generation"`
		SaveSeconds float64                     `json:"save_seconds"`
		Files       map[string]contract.FileRef `json:"files"`
	} `json:"myce_checkpoint"`
}

// accepted is .myce-accepted.json, which the helper reads.
type acceptedRecord struct {
	Protocol   string           `json:"protocol"`
	Generation int64            `json:"generation"`
	Marker     contract.FileRef `json:"marker"`
}

// readMarker reads and checks the newest generation's marker: at most 1 MiB,
// the files protocol, a positive generation, and every file a clean path
// under generation-N/. Names ending .tmp never count.
func readMarker(dir string) ([]byte, marker, error) {
	var m marker
	f, err := os.Open(filepath.Join(dir, contract.CheckpointMarker))
	if err != nil {
		return nil, m, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, markerLimit+1))
	if err != nil {
		return nil, m, err
	}
	if len(data) > markerLimit || json.Unmarshal(data, &m) != nil || m.Protocol != contract.CheckpointProtocolFiles ||
		m.Body.Generation <= 0 || len(m.Body.Files) == 0 {
		return data, m, errInvalidGeneration
	}
	prefix := contract.CheckpointGenerationDir + strconv.FormatInt(m.Body.Generation, 10) + "/"
	for name, ref := range m.Body.Files {
		if strings.HasSuffix(name, ".tmp") {
			delete(m.Body.Files, name)
			continue
		}
		if !strings.HasPrefix(name, prefix) || !cleanName(name) || !validRef(ref) {
			return data, m, errInvalidGeneration
		}
	}
	return data, m, nil
}

var errInvalidGeneration = errors.New("checkpoint generation is invalid")

// Run publishes each newer generation until ctx ends or the queue says the
// attempt is no longer current (contract.ErrStale), which it returns.
func (p *publisher) Run(ctx context.Context, dir string, ref contract.AttemptRef, api contract.WorkerAPI) error {
	p.mu.Lock()
	p.dir, p.ref, p.api = dir, ref, api
	p.mu.Unlock()
	for {
		if err := p.publish(ctx); errors.Is(err, contract.ErrStale) {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(p.poll):
		}
	}
}

// Final publishes the newest generation once more after the process exited:
// a save made on SIGTERM is published here.
func (p *publisher) Final(ctx context.Context) error {
	p.mu.Lock()
	ran := p.api != nil
	p.seen = nil
	p.mu.Unlock()
	if !ran {
		return errors.New("checkpoint publisher never ran")
	}
	return p.publish(ctx)
}

// publish sends the newest generation if it is newer than the accepted one.
// It names the generation in .myce-sending.json before uploading (the
// helper keeps that generation), uploads every file and the marker, asks the
// queue to accept it for this attempt, and then writes .myce-accepted.json and
// retires older generations. A generation newer than the accepted one is
// never deleted.
func (p *publisher) publish(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	info, err := os.Stat(filepath.Join(p.dir, contract.CheckpointMarker))
	if err != nil {
		return nil // no save yet
	}
	if p.seen != nil && os.SameFile(info, p.seen) && info.ModTime().Equal(p.seen.ModTime()) && info.Size() == p.seen.Size() {
		return nil
	}
	data, m, err := readMarker(p.dir)
	gen := m.Body.Generation
	if err != nil || gen <= p.accepted || gen <= p.refused {
		p.seen = info
		return err
	}
	sending := filepath.Join(p.dir, contract.CheckpointSending)
	if err := writeAtomic(sending, data); err != nil {
		return err
	}
	markerRef, err := p.t.Put(ctx, sending)
	if err != nil {
		return err
	}
	for name, want := range m.Body.Files {
		got, err := p.t.Put(ctx, filepath.Join(p.dir, filepath.FromSlash(name)))
		if err == nil && got != want {
			err = errInvalidGeneration
		}
		if errors.Is(err, errInvalidGeneration) || errors.Is(err, os.ErrNotExist) {
			p.refused, p.seen = gen, info
			return errInvalidGeneration
		}
		if err != nil {
			return err
		}
	}
	ack, err := p.api.PublishCheckpoint(ctx, contract.CheckpointPublication{
		Ref: p.ref, Machine: p.machine, Session: p.session, SaveSeconds: m.Body.SaveSeconds, Marker: markerRef,
		Checkpoint: contract.FileCheckpoint{Generation: gen, Files: m.Body.Files},
	})
	if err != nil {
		return err
	}
	if !ack.Accepted && ack.Generation < gen {
		return errors.New("the queue did not accept the checkpoint")
	}
	if err := p.acknowledge(gen, markerRef); err != nil {
		return err
	}
	p.seen = info
	return nil
}

// acknowledge records generation gen as accepted and retires the
// generations below it.
func (p *publisher) acknowledge(gen int64, markerRef contract.FileRef) error {
	data, _ := json.Marshal(acceptedRecord{Protocol: contract.CheckpointProtocolFiles, Generation: gen, Marker: markerRef})
	if err := writeAtomic(filepath.Join(p.dir, contract.CheckpointAccepted), data); err != nil {
		return err
	}
	p.accepted = gen
	entries, _ := os.ReadDir(p.dir)
	for _, e := range entries {
		n, ok := generationNumber(e.Name())
		if ok && e.IsDir() && n < gen {
			os.RemoveAll(filepath.Join(p.dir, e.Name()))
		}
	}
	return nil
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

// Restore places l.Resume in dir. Files already present with matching bytes
// stay; the rest come from the queue, verified. The marker is rewritten from
// the accepted record (the queue keeps the files, not the marker's bytes),
// with the measured save time, and acknowledged. A save the queue no longer
// has fails with checkpoint_floor_missing, and the job pauses for its owner.
func (p *publisher) Restore(ctx context.Context, dir string, l contract.Launch) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dir = dir
	if !l.Resumable || l.Resume == nil {
		return nil
	}
	cp := *l.Resume
	prefix := contract.CheckpointGenerationDir + strconv.FormatInt(cp.Generation, 10) + "/"
	for name, ref := range cp.Files {
		if !strings.HasPrefix(name, prefix) || !cleanName(name) || !validRef(ref) {
			return fail("checkpoint_restore", "invalid", "checkpoint_floor_missing", errInvalidGeneration)
		}
		dest := filepath.Join(dir, filepath.FromSlash(name))
		if got, err := hashFile(dest); err == nil && got == ref {
			continue
		}
		if err := p.t.Get(ctx, ref, dest); err != nil {
			var api *contract.APIError
			if errors.As(err, &api) && (api.Status == 404 || api.Status == 410) || errors.Is(err, ErrIntegrity) {
				return fail("checkpoint_restore", "not_found", "checkpoint_floor_missing", err)
			}
			return err
		}
	}
	var m marker
	m.Protocol = contract.CheckpointProtocolFiles
	m.Body.Generation, m.Body.Files, m.Body.SaveSeconds = cp.Generation, cp.Files, l.SaveTime.Seconds()
	data, _ := json.Marshal(m)
	if err := writeAtomic(filepath.Join(dir, contract.CheckpointMarker), data); err != nil {
		return err
	}
	return p.acknowledge(cp.Generation, contract.FileRef{SHA256: sha256Hex(data), SizeBytes: int64(len(data))})
}
