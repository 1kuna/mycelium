package command

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"math"
	"strings"
)

const (
	MaxBody   = 64 << 20
	MaxFields = 2 << 20
	Fragment  = 1<<20 - 4096
	chunkSize = 4 * Fragment
	MaxRecord = MaxBody + MaxFields + 3200
	version   = 1
	// WorkerExecutor adds launch and demand indexes to the ordered effects.
	// The wire format and existing canonicalizers stay at their own versions.
	WorkerExecutor = 2
	// PlanExecutor adds the planning pass and live preparation releases.
	PlanExecutor = 3
	// WriterExecutor adds machine controls and remaining maintenance events.
	WriterExecutor = 4
	// OpeningExecutor replays prepared placements with finite release sets.
	OpeningExecutor = 5
	// IndexedExecutor retains pre-opening decisions and uses packed index pages.
	IndexedExecutor = 6
	page            = 64 << 10
)

type Field uint8

const (
	First Field = iota
	Second
	Third
	RetryID
	Body
)

// Input describes one private spool, in field order, with no framing.
// Only successful capture or complete verification yields a usable Input.
type Input struct {
	Op           Op
	Lengths      [5]uint64
	Epoch        uint64
	RefusedBytes uint64
	Event        Event
	Digest       [32]byte
}

// Facts are assigned separately from the request. Semantic is the method-
// bound canonical digest (excluding check-in Retry), never the wire hash.
// Canonicalizer belongs to the receipt and can differ from Executor.
type Facts struct {
	Callback                                       Op
	StoreMachine, RefusedBytes                     uint64
	Remedy                                         uint8
	Executor, Canonicalizer                        uint16
	BaseIndex, BaseTerm, Sequence, Index, Term     uint64
	OpenedAt, Clock, Arrival                       int64
	Generation, UploadedBytes, Steps, ScratchBytes uint64
	Verdict                                        uint64
	Seed, Semantic, BaseRoot, Effects, ResultRoot  [32]byte
}

type descriptor struct {
	Magic          [4]byte
	Format, Width  uint16
	Chunks, Frames uint32
	Bytes          uint64
	Input          Input
	Facts          Facts
}

// Prefix and trailing SHA-256 cost 64 bytes per chunk. Fragment boundaries
// are explicit, even for the short last frame. No wire count drives a loop.
type prefix struct {
	Ordinal, Length, Count, Width uint32
	Fragments                     [4]uint32
}

func chunk(ordinal, remaining uint64) prefix {
	size := min(remaining, chunkSize)
	p := prefix{Ordinal: uint32(ordinal), Length: uint32(size), Width: 64}
	for size > 0 {
		n := min(size, Fragment)
		p.Fragments[p.Count] = uint32(n)
		p.Count++
		size -= n
	}
	return p
}

// Size checks every field before summing, converting or allocating.
func (in Input) Size() (uint64, error) {
	allowed := in.Op.shape()
	if allowed == 0 || in.Epoch > math.MaxInt64 || (in.Epoch == 0) != (in.Lengths[RetryID] == 0) {
		return 0, ErrFormat
	}
	if in.Op != RecordStoreRefusal && in.RefusedBytes != 0 {
		return 0, ErrFormat
	}
	if allowed == fixed {
		if in.Event.Op != in.Op || in.Event.Success > 1 || in.Lengths != [5]uint64{} {
			return 0, ErrFormat
		}
		return 0, nil
	}
	if in.Event != (Event{}) {
		return 0, ErrFormat
	}
	var fields uint64
	for i, flag := range [...]shape{first, second, third, 0, body} {
		n := in.Lengths[i]
		if flag != 0 && allowed&flag == 0 && n != 0 {
			return 0, ErrFormat
		}
		if flag == body {
			if n > MaxBody {
				return 0, ErrLimit
			}
		} else {
			if n > MaxFields-fields {
				return 0, ErrLimit
			}
			fields += n
		}
	}
	return fields + in.Lengths[Body], nil
}

func (in Input) Field(src io.ReaderAt, field Field) (*io.SectionReader, error) {
	if _, err := in.Size(); err != nil {
		return nil, err
	}
	if field > Body {
		return nil, ErrFormat
	}
	var offset int64
	for _, n := range in.Lengths[:field] {
		offset += int64(n)
	}
	return io.NewSectionReader(src, offset, int64(in.Lengths[field])), nil
}

func (e Event) Input() (Input, error) {
	in := Input{Op: e.Op, Event: e, Digest: sha256.Sum256(nil)}
	if _, err := in.Size(); err != nil {
		return Input{}, err
	}
	return in, nil
}

func Capture(dst io.Writer, req Request) (Input, error) {
	return capture(dst, req, false)
}

func capture(dst io.Writer, req Request, httpBody bool) (Input, error) {
	if req.Length < 0 && !(httpBody && req.Length == -1) {
		return Input{}, ErrFormat
	}
	in := Input{Op: req.Op, Epoch: req.Epoch, RefusedBytes: req.RefusedBytes}
	values := [...]string{req.First, req.Second, req.Third, req.RetryID}
	for i, v := range values {
		in.Lengths[i] = uint64(len(v))
	}
	in.Lengths[Body] = uint64(max(0, req.Length))
	if _, err := in.Size(); err != nil {
		return Input{}, err
	}
	if req.Op == SetSetting && req.First == healthSetting {
		return Input{}, ErrFormat
	}
	h := sha256.New()
	out := io.MultiWriter(dst, h)
	buf := make([]byte, page)
	for _, v := range values {
		if _, err := io.CopyBuffer(out, io.LimitReader(strings.NewReader(v), int64(len(v))), buf); err != nil {
			return Input{}, err
		}
	}
	if req.Body == nil {
		req.Body = strings.NewReader("")
	}
	limit := req.Length
	if limit < 0 {
		limit = MaxBody
	}
	if req.Op.shape()&body == 0 {
		limit = 0
	}
	n, err := io.CopyBuffer(out, io.LimitReader(req.Body, limit), buf)
	if err != nil {
		return Input{}, err
	}
	if req.Length >= 0 && n != req.Length {
		return Input{}, io.ErrUnexpectedEOF
	}
	if err := end(req.Body); err != nil {
		return Input{}, err
	}
	in.Lengths[Body] = uint64(n)
	copy(in.Digest[:], h.Sum(nil))
	return in, nil
}

func end(r io.Reader) error {
	var extra [1]byte
	n, err := io.ReadFull(r, extra[:])
	if n != 0 {
		return ErrLimit
	}
	if err != io.EOF {
		return err
	}
	return nil
}

func describe(in Input, facts Facts) (descriptor, error) {
	n, err := in.Size()
	if err != nil {
		return descriptor{}, err
	}
	// Worker rounds negotiate retry identity independently of the log
	// format. The executor must still provide the exact selected decoder.
	known := facts.Canonicalizer == version || in.Op == Checkin && facts.Canonicalizer == 2
	if (facts.Executor < 1 || facts.Executor > IndexedExecutor) || !known || facts.Verdict > 1 || !in.Op.allowsCallback(facts) {
		return descriptor{}, ErrFormat
	}
	count := (n + chunkSize - 1) / chunkSize
	frames := (n + Fragment - 1) / Fragment
	width := binary.Size(descriptor{}) + sha256.Size
	size := uint64(width) + n + count*64
	// Leave space for Raft's widest message and entry headers.
	if width+128 > 1024 || count > 17 || frames > 67 || size+128 > n+1024+128*count || size+128 > MaxRecord {
		return descriptor{}, ErrLimit
	}
	return descriptor{Magic: [4]byte{'M', 'Y', 'C', 'Q'}, Format: version, Width: uint16(width),
		Chunks: uint32(count), Frames: uint32(frames), Bytes: size, Input: in, Facts: facts}, nil
}

// SegmentSize counts framed chunks following the descriptor.
func (in Input) SegmentSize() (uint64, error) {
	n, err := in.Size()
	if err != nil {
		return 0, err
	}
	return n + 64*((n+chunkSize-1)/chunkSize), nil
}

// Encode streams a proposal from its original private spool. Discard the
// destination on any failure, including a spool changed since capture.
func (in Input) Encode(dst io.Writer, src io.Reader, facts Facts) error {
	raw, err := in.Descriptor(facts)
	if err != nil {
		return err
	}
	if _, err := dst.Write(raw); err != nil {
		return err
	}
	return in.WriteSegment(dst, src)
}

// Descriptor is the fixed-width part of the entry accepted by Raft.
func (in Input) Descriptor(f Facts) ([]byte, error) {
	d, err := describe(in, f)
	if err != nil {
		return nil, err
	}
	raw, err := binary.Append(nil, binary.BigEndian, d)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(raw)
	return append(raw, sum[:]...), nil
}

// WriteSegment verifies the source while writing its framed chunks.
func (in Input) WriteSegment(dst io.Writer, src io.Reader) error {
	if _, err := in.Size(); err != nil {
		return err
	}
	return in.transfer(dst, src, false)
}

// Decode is the common gate for receipt and recovery. No caller may
// publish the private destination before validating the entire record.
func Decode(dst io.Writer, src io.Reader) (Input, Facts, error) {
	in, facts, err := readDescriptor(src)
	if err != nil {
		return Input{}, Facts{}, err
	}
	if err := in.transfer(dst, src, true); err != nil {
		return Input{}, Facts{}, err
	}
	return in, facts, nil
}

// DescriptorSize is the fixed prefix carried by Raft. The remaining
// framed chunks live in the immutable segment named by this prefix.
func DescriptorSize() int { return binary.Size(descriptor{}) + sha256.Size }

// Inspect verifies the descriptor alone. Stepping, voting after restart
// and execution also require Decode over the descriptor and its segment.
func Inspect(raw []byte) (Input, Facts, error) {
	if len(raw) != DescriptorSize() {
		return Input{}, Facts{}, ErrFormat
	}
	return readDescriptor(bytes.NewReader(raw))
}

func readDescriptor(src io.Reader) (Input, Facts, error) {
	var d descriptor
	h := sha256.New()
	if err := binary.Read(io.TeeReader(src, h), binary.BigEndian, &d); err != nil {
		return Input{}, Facts{}, err
	}
	want, err := describe(d.Input, d.Facts)
	if err != nil {
		return Input{}, Facts{}, err
	}
	if d != want {
		return Input{}, Facts{}, ErrFormat
	}
	var sum [32]byte
	if _, err := io.ReadFull(src, sum[:]); err != nil {
		return Input{}, Facts{}, err
	}
	if sum != [32]byte(h.Sum(nil)) {
		return Input{}, Facts{}, ErrIntegrity
	}
	return d.Input, d.Facts, nil
}

func (in Input) transfer(dst io.Writer, src io.Reader, decode bool) error {
	remaining, err := in.Size()
	if err != nil {
		return err
	}
	whole := sha256.New()
	buf := make([]byte, page)
	for i := uint64(0); remaining > 0; i++ {
		p := chunk(i, remaining)
		if decode {
			var got prefix
			if err := binary.Read(src, binary.BigEndian, &got); err != nil {
				return err
			}
			if got != p {
				return ErrFormat
			}
		} else if err := binary.Write(dst, binary.BigEndian, p); err != nil {
			return err
		}
		part := sha256.New()
		payload := io.LimitReader(src, int64(p.Length))
		out := io.MultiWriter(dst, whole, part)
		if i == 0 && in.Op == SetSetting && in.Lengths[First] == uint64(len(healthSetting)) {
			key := buf[:len(healthSetting)]
			if _, err := io.ReadFull(payload, key); err != nil {
				return err
			}
			if string(key) == healthSetting {
				return ErrFormat
			}
			payload = io.MultiReader(strings.NewReader(string(key)), payload)
		}
		n, err := io.CopyBuffer(out, payload, buf)
		if err != nil {
			return err
		}
		if n != int64(p.Length) {
			return io.ErrUnexpectedEOF
		}
		if decode {
			var got [32]byte
			if _, err := io.ReadFull(src, got[:]); err != nil {
				return err
			}
			if got != [32]byte(part.Sum(nil)) {
				return ErrIntegrity
			}
		} else if err := binary.Write(dst, binary.BigEndian, part.Sum(nil)); err != nil {
			return err
		}
		remaining -= uint64(n)
	}
	if in.Digest != [32]byte(whole.Sum(nil)) {
		return ErrIntegrity
	}
	return end(src)
}

const healthSetting = "api.health.deliveries"

// ExecutionID names a private checkpoint before its output is known.
// Recovery derives the same key from the committed descriptor even if
// fresh execution now disagrees or cannot run.
func (in Input) ExecutionID(f Facts) [32]byte {
	f.Steps, f.ResultRoot, f.Effects = 0, [32]byte{}, [32]byte{}
	h := sha256.New()
	binary.Write(h, binary.BigEndian, in)
	binary.Write(h, binary.BigEndian, f)
	return [32]byte(h.Sum(nil))
}
