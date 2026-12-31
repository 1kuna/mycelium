// Package planrecord captures committed planning passes for offline replay.
package planrecord

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ugorji/go/codec"
	"mycelium/v7/contract"
)

const (
	dayLimit      = 2 << 30
	totalLimit    = 6 << 30
	frameLimit    = 4 << 20
	rawFrameLimit = 8 * frameLimit
	maxFrameJobs  = 2048
	maxFrameHosts = 128
	maxFramePairs = 32768
	closeLimit    = time.Second
	quietEvery    = 5 * time.Second
	legacyFormat  = "mycelium-replay-2"
	legacySuffix  = ".replay.mpk.gz"
	suffix        = ".replay.mpk.zst"
)

var handle = func() *codec.MsgpackHandle {
	h := new(codec.MsgpackHandle)
	// Snapshot fields hidden from API JSON still affect decisions.
	h.TypeInfos = codec.NewTypeInfos([]string{"codec"})
	h.Canonical = true
	h.WriteExt = true
	return h
}()

// Frame pairs the input with the plan committed by the queue. The queue can
// add standby and prefetch bookkeeping after the planner returns.
type Frame struct {
	Input   contract.Snapshot
	Plan    contract.Plan
	Skipped uint64 // passes intentionally sampled out before this frame
	Dropped uint64 // other missing passes before this frame
}

// Read opens a plan recording, including older gzip segments. An interrupted
// final frame is ignored; corruption in a complete frame is an error.
func Read(in io.Reader) (*Decoder, io.Closer, error) {
	reader := bufio.NewReader(in)
	if magic, _ := reader.Peek(len(zstdMagic)); string(magic) == zstdMagic {
		return readZstd(reader)
	}
	stream, err := gzip.NewReader(reader)
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		d := &Decoder{ended: true}
		return d, d, nil
	}
	if err != nil {
		return nil, nil, err
	}
	stream.Multistream(false)
	if string(stream.Extra) != legacyFormat {
		_ = stream.Close()
		return nil, nil, errors.New("unsupported plan recording format")
	}
	d := &Decoder{reader: reader, stream: stream, first: true}
	return d, d, nil
}

type Decoder struct {
	reader *bufio.Reader
	stream *gzip.Reader
	packed *zstdCapture
	first  bool
	ended  bool
}

func (d *Decoder) Decode(frame *Frame) error {
	data, err := d.payload()
	if err != nil {
		return err
	}
	if err := codec.NewDecoderBytes(data, handle).Decode(frame); err != nil {
		return fmt.Errorf("invalid encoded plan recording frame: %v", err)
	}
	restoreLocks(frame)
	return nil
}

// payload returns the approved bytes before restoring planner-only values.
func (d *Decoder) payload() ([]byte, error) {
	if d.ended {
		return nil, io.EOF
	}
	if d.packed != nil {
		data, err := d.packed.next()
		if err != nil {
			return nil, d.end(err)
		}
		return data, nil
	}
	if !d.first {
		if err := d.stream.Reset(d.reader); err != nil {
			return nil, d.end(err)
		}
		d.stream.Multistream(false)
		if string(d.stream.Extra) != legacyFormat {
			return nil, errors.New("unsupported plan recording format")
		}
	}
	d.first = false
	data, err := io.ReadAll(io.LimitReader(d.stream, rawFrameLimit+1))
	if err != nil {
		return nil, d.end(err)
	}
	if len(data) > rawFrameLimit {
		return nil, errFrameLimit
	}
	return data, nil
}

func (d *Decoder) Close() error {
	if d.packed != nil {
		d.packed.Close()
	}
	if d.stream == nil {
		return nil
	}
	err := d.stream.Close()
	if d.ended && errors.Is(err, io.ErrUnexpectedEOF) {
		return nil
	}
	return err
}

func (d *Decoder) end(err error) error {
	d.ended = true
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return io.EOF
	}
	return err
}

// SameActions compares ordered starts and stops and decisions to yield a build.
// It ignores explanatory text.
func SameActions(a, b contract.Plan) bool {
	if len(a.Starts) != len(b.Starts) || len(a.Stops) != len(b.Stops) {
		return false
	}
	for i, start := range a.Starts {
		other := b.Starts[i]
		start.Why, start.HostChoice = "", ""
		other.Why, other.HostChoice = "", ""
		if !reflect.DeepEqual(start, other) {
			return false
		}
	}
	for i, stop := range a.Stops {
		if stop != b.Stops[i] {
			return false
		}
	}
	if !maps.Equal(a.Yields, b.Yields) || !maps.EqualFunc(a.BuildStops, b.BuildStops, maps.Equal[map[string]string, map[string]string]) ||
		len(a.Builds) != len(b.Builds) {
		return false
	}
	for machine, builds := range a.Builds {
		others, ok := b.Builds[machine]
		if !ok || !slices.EqualFunc(builds, others, func(a, b *contract.Build) bool {
			if a == nil || b == nil {
				return a == b
			}
			return a.Replaces == b.Replaces && a.RAM == b.RAM
		}) {
			return false
		}
	}
	return true
}

type pairing struct {
	input               contract.Snapshot
	plan                contract.Plan
	seen, skipped, full uint64
}

// Recorder owns one asynchronous writer and one pending slot. The queue's
// Watch hook supplies immutable views, just as it does for the watch page.
type Recorder struct {
	queue    chan pairing
	done     chan struct{}
	disabled atomic.Bool

	// Close excludes sends before it closes the channel. An offer never
	// waits for this lock.
	mu        sync.Mutex
	closed    bool
	seen      uint64
	skipped   uint64
	full      uint64
	losses    dropCounts // published when the writer exits
	lastQuiet time.Time
	written   uint64 // published when the writer exits
}

// Open starts a writer for an existing private local directory. Filesystem
// checks, locking and measurement run on the writer, outside queue startup.
func Open(dir string) *Recorder {
	return startRecorder(dir, openLocal)
}

func startRecorder(dir string, open func(string) (*os.Root, *os.File, error)) *Recorder {
	r := &Recorder{queue: make(chan pairing, 1), done: make(chan struct{})}
	go r.run(dir, open)
	return r
}

// Offer runs under the queue lock. Offer starts and stops at every pass
// and sample quieter passes. A busy writer loses the next capture.
func (r *Recorder) Offer(input contract.Snapshot, plan contract.Plan) {
	if !r.mu.TryLock() {
		return
	}
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	r.seen++
	if r.disabled.Load() {
		return
	}
	if len(plan.Starts) == 0 && len(plan.Stops) == 0 {
		if !r.lastQuiet.IsZero() && !input.Now.Before(r.lastQuiet) && input.Now.Sub(r.lastQuiet) < quietEvery {
			r.skipped++
			return
		}
		r.lastQuiet = input.Now
	}
	select {
	case r.queue <- pairing{input, plan, r.seen, r.skipped, r.full}:
	default:
		r.full++
	}
}

func (r *Recorder) Close() {
	r.mu.Lock()
	if !r.closed {
		r.closed = true
		close(r.queue)
	}
	r.mu.Unlock()
	timer := time.NewTimer(closeLimit)
	defer timer.Stop()
	select {
	case <-r.done:
		log.Printf("queue: plan recording closed: %d frames, %d skips, %d drops, %s",
			r.written, r.skipped, r.seen-r.skipped-r.written, r.losses.withBuffer(r.full))
	case <-timer.C:
		r.disabled.Store(true)
		log.Print("queue: plan recording did not close within 1s")
	}
}

func (r *Recorder) run(dir string, open func(string) (*os.Root, *os.File, error)) {
	defer close(r.done)
	defer r.disabled.Store(true)
	root, lock, err := open(dir)
	if err != nil {
		log.Printf("queue: plan recording is off: %v", err)
		return
	}
	defer root.Close()
	defer lock.Close()
	if r.disabled.Load() {
		return
	}
	w := &writer{root: root, days: map[string]int64{}, dayLimit: dayLimit, totalLimit: totalLimit}
	if err := w.measure(lock); err != nil {
		log.Printf("queue: plan recording is off: %v", err)
		return
	}
	defer func() {
		if recover() != nil {
			// A codec panic may contain planner data. Leave it out of logs.
			log.Print("queue: plan recording stopped after an encoder panic")
			_ = w.closeSegment()
		} else if err := w.finishSegment(); err != nil {
			log.Printf("queue: plan recording stopped: %v", err)
		}
		r.written, r.losses = uint64(w.frames), w.losses
	}()
	var lastDrops uint64
	for pair := range r.queue {
		if r.disabled.Load() {
			return
		}
		at := time.Now().UTC() // disk budgets follow the host day, not the planner clock
		frame := Frame{Input: pair.input, Plan: pair.plan,
			Skipped: pair.skipped, Dropped: pair.seen - pair.skipped - uint64(w.frames) - 1}
		size, err := w.write(at, frame)
		if err != nil {
			log.Printf("queue: plan recording stopped: %v", err)
			return
		}
		if size > 0 && (w.frames == 1 || w.frames%1024 == 0 || frame.Dropped != lastDrops) {
			log.Printf("queue: plan recording: %d frames, %d bytes in latest frame, %d bytes today, %d skips, %d drops, %s",
				w.frames, size, w.days[w.day], frame.Skipped, frame.Dropped, w.losses.withBuffer(pair.full))
			lastDrops = frame.Dropped
		}
	}
}

type writer struct {
	projector            projector
	root                 *os.Root
	file                 *os.File
	raw                  bytes.Buffer
	packed               captureEncoder
	day                  string
	days                 map[string]int64
	total, frames        int64
	losses               dropCounts
	dayLimit, totalLimit int64
}

func (w *writer) measure(dir *os.File) error {
	entries, err := dir.ReadDir(-1)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		day, _, valid := strings.Cut(name, "_")
		if !valid || !(strings.HasSuffix(name, suffix) || strings.HasSuffix(name, legacySuffix)) {
			return errors.New("plan recording requires its own directory")
		}
		if _, err := time.Parse(time.DateOnly, day); err != nil {
			return errors.New("invalid plan recording segment name")
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
			return errors.New("plan recording segment is not private")
		}
		w.days[day] += info.Size()
		w.total += info.Size()
	}
	return nil
}

func (w *writer) write(at time.Time, frame Frame) (int, error) {
	day := at.Format(time.DateOnly)
	jobs, hosts := len(frame.Input.Jobs), len(frame.Input.Machines)
	if w.remaining(day) <= 0 {
		w.dropForBudget(day)
		return 0, nil
	}
	if jobs > maxFrameJobs || hosts > maxFrameHosts || jobs*hosts > maxFramePairs {
		w.losses.add(frameTooLarge)
		return 0, nil
	}
	if w.projector.key == "" {
		w.projector = newProjector()
	}
	safe, field := w.projector.frame(frame)
	if field != "" {
		w.losses[privacyGuard]++
		if rejected := w.losses[privacyGuard]; rejected == 1 || rejected%1024 == 0 {
			log.Printf("queue: plan recording rejected %d frames, unapproved field %s", rejected, field)
		}
		return 0, nil
	}
	w.raw.Reset()
	raw := &boundedWriter{out: &w.raw, left: rawFrameLimit}
	if err := codec.NewEncoder(raw, handle).Encode(&safe); err != nil {
		if raw.exceeded {
			w.losses.add(frameTooLarge)
			return 0, nil
		}
		return 0, errors.New("could not encode plan recording frame")
	}
	return w.writePayload(at, day, w.raw.Bytes())
}

func (w *writer) remaining(day string) int64 {
	return min(w.dayLimit-w.days[day], w.totalLimit-w.total)
}

func (w *writer) closeSegment() error {
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

func (w *writer) finishSegment() error {
	if w.file == nil {
		return nil
	}
	w.packed.bound(w.remaining(w.day))
	err := w.packed.stream.Close()
	switch {
	case w.packed.limit.exceeded:
		// Complete frames already on disk can be read without the footer.
		err = nil
	case err == nil:
		_, err = w.appendPacked()
	}
	return errors.Join(err, w.closeSegment())
}

func (w *writer) writePayload(at time.Time, day string, data []byte) (int, error) {
	if w.day != day {
		if err := w.finishSegment(); err != nil {
			return 0, err
		}
	}
	budget := min(frameLimit, w.remaining(day))
	if budget <= 0 {
		w.dropForBudget(day)
		return 0, nil
	}
	w.packed.bound(budget)
	if err := w.packed.encode(data, w.file == nil); err != nil {
		// A failed flush changed the compression history, so a later frame
		// needs a new segment. Every earlier frame was already flushed.
		closeErr := w.closeSegment()
		if w.packed.limit.exceeded {
			if budget == frameLimit {
				w.losses.add(frameTooLarge)
			} else {
				w.dropForBudget(day)
			}
			return 0, closeErr
		}
		return 0, errors.Join(err, closeErr)
	}
	if w.file == nil {
		name := fmt.Sprintf("%s_%d%s", day, at.UnixNano(), suffix)
		file, err := w.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return 0, err
		}
		w.file, w.day = file, day
	}
	n, err := w.appendPacked()
	if err != nil {
		return n, errors.Join(err, w.closeSegment())
	}
	w.frames++
	return n, nil
}

func (w *writer) appendPacked() (int, error) {
	n, err := w.file.Write(w.packed.buf.Bytes())
	w.days[w.day] += int64(n)
	w.total += int64(n)
	return n, err
}

// Loss reasons stay in the queue log. The recording carries the cumulative
// total so existing replay tools can keep checking for gaps.
type dropReason int

const (
	frameTooLarge dropReason = iota
	dailyLimit
	directoryLimit
	privacyGuard
)

var dropLabels = [...]string{"frame_too_large", "daily_limit", "total_limit", "privacy_guard"}

type dropCounts [len(dropLabels)]uint64

func (d *dropCounts) add(reason dropReason) {
	d[reason]++
	if d[reason] == 1 {
		log.Printf("queue: plan recording dropped a frame: %s", dropLabels[reason])
	}
}

func (d dropCounts) withBuffer(full uint64) string {
	return fmt.Sprintf("buffer_full=%d frame_too_large=%d daily_limit=%d total_limit=%d privacy_guard=%d",
		full, d[frameTooLarge], d[dailyLimit], d[directoryLimit], d[privacyGuard])
}

func (w *writer) dropForBudget(day string) {
	if w.totalLimit-w.total <= w.dayLimit-w.days[day] {
		w.losses.add(directoryLimit)
	} else {
		w.losses.add(dailyLimit)
	}
}

var errFrameLimit = errors.New("plan recording frame exceeds its budget")

type boundedWriter struct {
	out      io.Writer
	left     int64
	exceeded bool
}

func (w *boundedWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.left {
		w.exceeded = true
		return 0, errFrameLimit
	}
	n, err := w.out.Write(p)
	w.left -= int64(n)
	return n, err
}
