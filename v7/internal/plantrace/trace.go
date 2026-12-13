// Package plantrace captures private planner inputs and committed outcomes.
// The queue publishes immutable snapshots without waiting on the writer.
package plantrace

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"io"
	"slices"
	"sync"
	"time"

	"mycelium/v7/contract"
)

const MaxBytes = 128 << 20

type Event struct {
	Sequence uint64
	At       time.Time
	Plan     *Decision
	Contact  *Contact
	Complete *Completion
}

// Completion is emitted only after the writer drains a closed interval.
// A failed or full destination cannot produce a valid final frame.
type Completion struct {
	Events  uint64
	Dropped uint64
}

type Decision struct {
	Input       contract.Snapshot
	Grants      []contract.AttemptRef
	Ranked      []string
	Starts      []contract.Start
	Stops       []contract.Stop
	PrewarmJobs map[string][]string
	EmptyAllow  []int
}

type Contact struct {
	Machine     contract.MachineView
	Session     string
	Round       uint64
	Starts      []contract.AttemptRef
	Reports     []Phase
	Preparation string
}

type Phase struct {
	Ref       contract.AttemptRef
	Phase     contract.AttemptPhase
	Started   bool
	StartedAt *time.Time
}

// Recorder has a single producer under the queue lock. Missing sequences
// invalidate a replay interval. A slow or failed writer cannot delay admission.
type Recorder struct {
	events chan Event
	totals Completion
	mu     sync.Mutex
	closed bool
}

func New() *Recorder { return &Recorder{events: make(chan Event, 4)} }

func (r *Recorder) Record(e Event) {
	if !r.mu.TryLock() {
		return
	}
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	r.totals.Events++
	e.Sequence = r.totals.Events
	select {
	case r.events <- e:
	default:
		r.totals.Dropped++
	}
	// Finish a bounded interval without requiring a queue restart.
	if r.totals.Events == 4096 {
		r.closed = true
		close(r.events)
	}
}

// Strip submitted files and build commands. Only scheduling metadata
// enters the trace. Preserve nil versus empty placement restrictions.
func recipe(r contract.EnvironmentRecipe) contract.EnvironmentRecipe {
	r.Files, r.Assets, r.Build, r.Launch, r.Preparation = nil, nil, nil, nil, nil
	return r
}

func (d *Decision) project() {
	d.Input.Jobs = slices.Clone(d.Input.Jobs)
	for i := range d.Input.Jobs {
		j := &d.Input.Jobs[i]
		if j.Allowed != nil && len(j.Allowed) == 0 {
			d.EmptyAllow = append(d.EmptyAllow, i)
		}
		j.Variants = slices.Clone(j.Variants)
		for k := range j.Variants {
			v := &j.Variants[k]
			if v.Environment != nil {
				main := recipe(*v.Environment)
				v.Environment = &main
			}
			v.SidecarEnvironments = slices.Clone(v.SidecarEnvironments)
			for a, side := range v.SidecarEnvironments {
				v.SidecarEnvironments[a] = recipe(side)
			}
		}
	}
}

// Write records independently compressed frames so an interrupted tail
// cannot destroy earlier observations. Encoding and I/O run off the queue.
func (r *Recorder) Write(w io.Writer, limit int) error {
	defer func() {
		r.Close()
		for range r.events {
		}
	}()
	for e := range r.events {
		if e.Plan != nil {
			d := *e.Plan
			d.project()
			e.Plan = &d
		}
		if err := writeFrame(w, e, &limit); err != nil {
			return err
		}
	}
	return writeFrame(w, Event{Sequence: r.totals.Events + 1, Complete: &r.totals}, &limit)
}

func writeFrame(w io.Writer, e Event, limit *int) error {
	var frame bytes.Buffer
	z, err := gzip.NewWriterLevel(&frame, gzip.BestSpeed)
	if err != nil {
		return err
	}
	if err := gob.NewEncoder(z).Encode(e); err != nil {
		return err
	}
	if err := z.Close(); err != nil {
		return err
	}
	if frame.Len()+4 > *limit {
		return io.ErrShortWrite
	}
	*limit -= frame.Len() + 4
	if err := binary.Write(w, binary.BigEndian, uint32(frame.Len())); err != nil {
		return err
	}
	if _, err := frame.WriteTo(w); err != nil {
		return err
	}
	return nil
}

func (r *Recorder) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.closed {
		r.closed = true
		close(r.events)
	}
}

// Read consumes one frame from a trusted private recording.
func Read(r io.Reader) (Event, error) {
	var size uint32
	var e Event
	if err := binary.Read(r, binary.BigEndian, &size); err != nil {
		return e, err
	}
	if size == 0 || size > MaxBytes {
		return e, errors.New("invalid trace frame")
	}
	frame := make([]byte, size)
	if _, err := io.ReadFull(r, frame); err != nil {
		return e, io.ErrUnexpectedEOF
	}
	z, err := gzip.NewReader(bytes.NewReader(frame))
	if err != nil {
		return e, errors.New("invalid trace compression")
	}
	defer z.Close()
	if err := gob.NewDecoder(z).Decode(&e); err != nil {
		return e, errors.New("invalid trace event")
	}
	if _, err := io.Copy(io.Discard, z); err != nil {
		return e, err
	}
	if e.Plan != nil {
		for _, i := range e.Plan.EmptyAllow {
			if i < 0 || i >= len(e.Plan.Input.Jobs) {
				return e, errors.New("invalid trace job")
			}
			e.Plan.Input.Jobs[i].Allowed = []string{}
		}
	}
	return e, nil
}
