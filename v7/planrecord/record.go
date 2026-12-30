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
	format        = "mycelium-replay-2"
	suffix        = ".replay.mpk.gz"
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

// Read opens one independently checksummed gzip member per frame. An
// interrupted final member is ignored; a corrupt complete member is an error.
func Read(in io.Reader) (*Decoder, io.Closer, error) {
	reader := bufio.NewReader(in)
	stream, err := gzip.NewReader(reader)
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		d := &Decoder{ended: true}
		return d, d, nil
	}
	if err != nil {
		return nil, nil, err
	}
	stream.Multistream(false)
	if string(stream.Extra) != format {
		_ = stream.Close()
		return nil, nil, errors.New("unsupported plan recording format")
	}
	d := &Decoder{reader: reader, stream: stream, first: true}
	return d, d, nil
}

type Decoder struct {
	reader *bufio.Reader
	stream *gzip.Reader
	first  bool
	ended  bool
}

func (d *Decoder) Decode(frame *Frame) error {
	if d.ended {
		return io.EOF
	}
	if !d.first {
		if err := d.stream.Reset(d.reader); err != nil {
			return d.end(err)
		}
		d.stream.Multistream(false)
		if string(d.stream.Extra) != format {
			return errors.New("unsupported plan recording format")
		}
	}
	d.first = false
	data, err := io.ReadAll(io.LimitReader(d.stream, rawFrameLimit+1))
	if err != nil {
		return d.end(err)
	}
	if len(data) > rawFrameLimit {
		return errFrameLimit
	}
	if err := codec.NewDecoderBytes(data, handle).Decode(frame); err != nil {
		return fmt.Errorf("invalid encoded plan recording frame: %v", err)
	}
	restoreLocks(frame)
	return nil
}

func (d *Decoder) Close() error {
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
	if !maps.Equal(a.Yields, b.Yields) || len(a.Builds) != len(b.Builds) {
		return false
	}
	for machine, builds := range a.Builds {
		others, ok := b.Builds[machine]
		if !ok || !slices.EqualFunc(builds, others, func(a, b *contract.Build) bool {
			if a == nil || b == nil {
				return a == b
			}
			return a.Replaces == b.Replaces
		}) {
			return false
		}
	}
	return true
}

type pairing struct {
	input         contract.Snapshot
	plan          contract.Plan
	seen, skipped uint64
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
	case r.queue <- pairing{input, plan, r.seen, r.skipped}:
	default:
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
		log.Printf("queue: plan recording closed: %d frames, %d skips, %d drops", r.written, r.skipped, r.seen-r.skipped-r.written)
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
		}
		r.written = uint64(w.frames)
		if w.file != nil {
			_ = w.file.Close()
		}
	}()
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
		if size > 0 && (w.frames == 1 || w.frames%1024 == 0) {
			log.Printf("queue: plan recording: %d frames, %d bytes in latest frame, %d bytes today, %d skips, %d drops",
				w.frames, size, w.days[w.day], frame.Skipped, frame.Dropped)
		}
	}
}

type writer struct {
	projector            projector
	root                 *os.Root
	file                 *os.File
	buf                  bytes.Buffer
	stream               *gzip.Writer
	day                  string
	days                 map[string]int64
	total, frames        int64
	rejected             uint64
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
		if !valid || !strings.HasSuffix(name, suffix) {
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
	budget := min(frameLimit, w.dayLimit-w.days[day], w.totalLimit-w.total)
	jobs, hosts := len(frame.Input.Jobs), len(frame.Input.Machines)
	if budget <= 0 || jobs > maxFrameJobs || hosts > maxFrameHosts || jobs*hosts > maxFramePairs {
		return 0, nil
	}
	if w.projector.key == "" {
		w.projector = newProjector()
	}
	safe, field := w.projector.frame(frame)
	if field != "" {
		w.rejected++
		if w.rejected == 1 || w.rejected%1024 == 0 {
			log.Printf("queue: plan recording rejected %d frames, unapproved field %s", w.rejected, field)
		}
		return 0, nil
	}
	w.buf.Reset()
	compressed := &boundedWriter{out: &w.buf, left: budget}
	if w.stream == nil {
		stream, err := gzip.NewWriterLevel(compressed, gzip.BestSpeed)
		if err != nil {
			return 0, err
		}
		w.stream = stream
	} else {
		w.stream.Reset(compressed)
	}
	w.stream.Extra = []byte(format)

	// The raw limit also bounds decoding a highly compressible frame.
	raw := &boundedWriter{out: w.stream, left: rawFrameLimit}
	if err := errors.Join(codec.NewEncoder(raw, handle).Encode(&safe), w.stream.Close()); err != nil {
		if raw.exceeded || compressed.exceeded {
			return 0, nil
		}
		return 0, errors.New("could not encode plan recording frame")
	}
	if w.day != day {
		if w.file != nil {
			if err := w.file.Close(); err != nil {
				return 0, err
			}
		}
		name := fmt.Sprintf("%s_%d%s", day, at.UnixNano(), suffix)
		file, err := w.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return 0, err
		}
		w.file, w.day = file, day
	}
	n, err := w.file.Write(w.buf.Bytes())
	w.days[day] += int64(n)
	w.total += int64(n)
	if err == nil {
		w.frames++
	}
	return n, err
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
