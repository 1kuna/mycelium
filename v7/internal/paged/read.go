package paged

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type pool uint8

const (
	ingress pool = iota
	preparation
	apply
	response
	decisionRead
	tickRead
	workerRead
	pools
)

type Stats struct {
	// Cumulative wall time. Sync measures FULL SQLite commits on the
	// confirmation and publication paths, including filesystem waits.
	Sync, Cleanup                 time.Duration
	AllocatedBytes, ReusableBytes int64 // SQLite projection after the last sweep
	StepReads, StepWrites         int64 // read/write split at maximum combined step work
	Current, Peak                 [pools]int64
	Readers, PeakReaders          int
	PinnedBytes, PeakPinnedBytes  int64
	Reclaims                      int64 // pieces of collection run
}

func (s *Store) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// admit takes a read slot, waiting while every slot is in use. A reader is
// never refused for load: it waits until a slot frees, its context ends or
// the store closes.
func (s *Store) admit(ctx context.Context, bulk bool) error {
	return s.admitRead(ctx, response, bulk)
}

func (s *Store) admitRead(ctx context.Context, lane pool, bulk bool) error {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return busy("store closed")
		}
		if s.take(lane, streamBytes, bulk) {
			s.mu.Unlock()
			return nil
		}
		if s.freed == nil {
			s.freed = make(chan struct{})
		}
		freed := s.freed
		s.mu.Unlock()
		select {
		case <-freed:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

// reserve takes writer-side working memory, refusing at once when the pool
// is full: only one writer runs, so a full pool means the writer is busy.
func (s *Store) reserve(p pool, n int64, bulk bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed && s.take(p, n, bulk)
}

// take is reserve's accounting. The caller holds s.mu.
func (s *Store) take(p pool, n int64, bulk bool) bool {
	limit := int64(poolSize)
	if p == response && bulk {
		limit -= controlReserve
	}
	if p == decisionRead || p == tickRead || p == workerRead {
		limit = streamBytes
	}
	if n > limit-s.stats.Current[p] {
		return false
	}
	s.stats.Current[p] += n
	s.stats.Peak[p] = max(s.stats.Peak[p], s.stats.Current[p])
	return true
}

func (s *Store) release(p pool, n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats.Current[p] -= n
	s.wake()
}

// wake lets waiting readers retry. The caller holds s.mu.
func (s *Store) wake() {
	if s.freed != nil {
		close(s.freed)
		s.freed = nil
	}
}

// ReadMeter counts payload copied outside private execution and directory
// records returned by lookups in either phase. The optional space filter
// also counts payload pages and directory records in the selected space
// across both phases.
type ReadMeter struct {
	Pages, Bytes atomic.Int64
	Records      atomic.Int64
	Space        Space
	SpacePages   atomic.Int64
	SpaceRecords atomic.Int64
}
type readMeterKey struct{}

func (m *ReadMeter) Context(ctx context.Context) context.Context {
	return context.WithValue(ctx, readMeterKey{}, m)
}

// View is valid only inside its Read callback, on one goroutine. A slow
// reader holds one pin and no open SQLite cursor between page fetches.
type View struct {
	memo    map[Key]any
	reader  *sql.DB
	meter   *ReadMeter
	cache   *leafCache
	seed    *Batch
	step    *stepTx
	store   *Store
	ctx     context.Context
	gen     generation
	changed <-chan struct{}
}

// Memo reuses decoded facts within an immutable pin, including its read steps.
func (v *View) Memo(key Key, read func() (any, error)) (any, error) {
	if v.seed != nil || v.step != nil && !v.step.readOnly {
		return read()
	}
	if value, ok := v.memo[key]; ok {
		return value, nil
	}
	value, err := read()
	if err == nil {
		if v.memo == nil {
			v.memo = make(map[Key]any)
		}
		v.memo[key] = value
	}
	return value, err
}

func (v *View) Root() Root { return v.gen.Root }

// Projection returns the immutable decoded state published with this root.
func (v *View) Projection() any { return v.gen.projection }

// PrimeProjection attaches the decoded state while opening the current root.
func (s *Store) PrimeProjection(root Root, projection any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.head.Root != root {
		return ErrBase
	}
	s.head.projection = projection
	return nil
}

func (s *Store) Read(ctx context.Context, fn func(*View) error) error {
	return s.read(ctx, response, s.readers, true, fn)
}

// ReadControl reserves buffer space and connections for short control reads.
func (s *Store) ReadControl(ctx context.Context, fn func(*View) error) error {
	return s.read(ctx, response, s.controlReads, false, fn)
}

// Writer input, tick preparation and worker replies each have a reserved
// slot and connection independent of request projections.
func (s *Store) ReadDecision(ctx context.Context, fn func(*View) error) error {
	return s.read(ctx, decisionRead, s.decisionReads, false, fn)
}

func (s *Store) ReadTick(ctx context.Context, fn func(*View) error) error {
	return s.read(ctx, tickRead, s.tickReads, false, fn)
}

func (s *Store) ReadWorker(ctx context.Context, fn func(*View) error) error {
	return s.read(ctx, workerRead, s.workerReads, false, fn)
}
func (v *View) Context() context.Context { return v.ctx }

func (s *Store) read(ctx context.Context, lane pool, readers *sql.DB, bulk bool, fn func(*View) error) error {
	if err := s.admitRead(ctx, lane, bulk); err != nil {
		return err
	}
	defer s.release(lane, streamBytes)
	if lane == response {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.limits.Lifetime)
		defer cancel()
	}
	return s.pinned(ctx, readers, fn)
}

// pin is one generation that readers still hold. Generations share their
// unchanged pages, so the disk every pin and the head need together is at
// most the oldest pinned generation plus what was written after it.
type pin struct {
	generation
	order   uint64 // publication order
	mark    int64  // bytes written when this generation was published
	readers int
	cause   error
	active  map[context.Context]context.CancelCauseFunc
}

// The caller holds s.mu. Cancel before releasing the publication lock so
// a reader cannot fetch another page after its generation loses protection.
func (p *pin) drop(cause error) {
	if p.cause != nil {
		return
	}
	if cause == nil {
		cause = context.Canceled
	}
	p.cause = cause
	for _, cancel := range p.active {
		cancel(cause)
	}
	p.active = nil
}

func (s *Store) oldest() *pin {
	var first *pin
	for _, p := range s.pins {
		if first == nil || p.order < first.order {
			first = p
		}
	}
	return first
}

// Caller holds s.mu.
func (s *Store) held() int64 {
	p := s.oldest()
	if p == nil {
		return 0
	}
	return p.Bytes + s.written - p.mark
}

func (s *Store) account() {
	s.stats.PinnedBytes = s.held()
	s.stats.PeakPinnedBytes = max(s.stats.PeakPinnedBytes, s.stats.PinnedBytes)
}

// A reader of the head holds nothing the head does not, so admission never
// depends on other readers. A reader left on an old generation is the one
// holding disk: publish drops it once that no longer fits.
func (s *Store) pinHead() (*pin, generation, <-chan struct{}, func()) {
	s.mu.Lock()
	g := s.head
	changed := s.changed
	p := s.pins[g.id]
	if p == nil {
		p = &pin{generation: g, order: s.order, mark: s.headMark, active: make(map[context.Context]context.CancelCauseFunc)}
		s.pins[g.id] = p
	}
	p.readers++
	s.stats.Readers++
	s.stats.PeakReaders = max(s.stats.Readers, s.stats.PeakReaders)
	s.account()
	s.mu.Unlock()
	unpin := sync.OnceFunc(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.stats.Readers--
		p.readers--
		if p.readers == 0 {
			if s.pins[g.id] == p {
				delete(s.pins, g.id)
				if g.id != s.head.id {
					s.scheduleCollection()
				}
			}
			p.drop(nil)
		}
		s.account()
	})
	return p, g, changed, unpin
}

type replyReadKey struct{}

// ReplyRead is one decision's continuation. Capturing its root is in
// memory only; reply I/O takes place after the decision owner's turn.
type ReplyRead struct {
	mu             sync.Mutex
	worker, closed bool
	read           func(context.Context, func(*View) error) error
	release        func()
}

func WithReplyRead(ctx context.Context, worker bool) (context.Context, *ReplyRead) {
	reply := &ReplyRead{worker: worker}
	return context.WithValue(ctx, replyReadKey{}, reply), reply
}

// CaptureReply must run after commitment and before admitting any successor.
func (s *Store) CaptureReply(ctx context.Context) {
	if reply, ok := ctx.Value(replyReadKey{}).(*ReplyRead); ok {
		reply.mu.Lock()
		defer reply.mu.Unlock()
		if !reply.closed {
			reply.read, reply.release = s.pinReply(reply.worker)
		}
	}
}

func (r *ReplyRead) Read(ctx context.Context, fn func(*View) error) error {
	r.mu.Lock()
	read := r.read
	r.mu.Unlock()
	if read == nil {
		return ErrBase
	}
	return read(ctx, fn)
}

func (r *ReplyRead) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed, r.read = true, nil
	if r.release != nil {
		r.release()
		r.release = nil
	}
}

func (s *Store) pinReply(worker bool) (func(context.Context, func(*View) error) error, func()) {
	p, g, changed, release := s.pinHead()
	lane, readers := response, s.controlReads
	if worker {
		lane, readers = workerRead, s.workerReads
	}
	return func(ctx context.Context, fn func(*View) error) error {
		if err := s.admitRead(ctx, lane, false); err != nil {
			return err
		}
		defer s.release(lane, streamBytes)
		if !worker {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, s.limits.Lifetime)
			defer cancel()
		}
		return s.readPin(ctx, readers, p, g, changed, release, fn)
	}, release
}

func (s *Store) pinned(ctx context.Context, readers *sql.DB, fn func(*View) error) error {
	p, g, changed, release := s.pinHead()
	return s.readPin(ctx, readers, p, g, changed, release, fn)
}

func (s *Store) readPin(ctx context.Context, readers *sql.DB, p *pin, g generation, changed <-chan struct{}, unpin func(), fn func(*View) error) error {
	// Expiry drops the root even if a downstream consumer is still
	// blocked. Every page fetch uses the cancelled context. Its buffer
	// reservation remains charged until the consumer actually returns.
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	s.mu.Lock()
	if cause := p.cause; cause != nil {
		cancel(cause)
	} else {
		p.active[ctx] = cancel
	}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(p.active, ctx)
		s.mu.Unlock()
	}()
	stop := context.AfterFunc(ctx, unpin)
	defer stop()
	defer unpin()
	if err := ctx.Err(); err != nil {
		return context.Cause(ctx)
	}
	meter, _ := ctx.Value(readMeterKey{}).(*ReadMeter)
	// Every pin refers to a committed generation, including subscriptions
	// and command inputs that enter here without going through Read.
	v := &View{store: s, reader: readers, ctx: ctx, gen: g, changed: changed, meter: meter}
	if g.id < 0 {
		v.cache = new(leafCache)
	}
	err := fn(v)
	// A dropped reader fails on whichever page fetch comes next.
	// database/sql can finish automatic rollback before a pinned step
	// observes cancellation. Report the cause only for that race.
	if cause := context.Cause(ctx); errors.Is(cause, ErrBusy) || cause != nil && err == sql.ErrTxDone {
		return cause
	}
	if err != nil {
		return err
	}
	return ctx.Err()
}

// Subscribe streams a local event index, advancing only after a complete
// delivery. Return false from deliver to stop at that cursor. A subscriber
// waiting for publication holds neither a slot nor a pin. When a read
// expires, resume after the last delivered record with a fresh pin.
func (s *Store) Subscribe(ctx context.Context, after Key, deliver func(context.Context, *View, Record) (bool, error)) (Key, error) {
	if after.Space != Event {
		return after, ErrBase
	}
	for {
		if err := ctx.Err(); err != nil {
			return after, err
		}
		var changed <-chan struct{}
		if err := s.admit(ctx, true); err != nil {
			return after, err
		}
		readCtx, cancel := context.WithTimeout(ctx, s.limits.Lifetime)
		var stopped bool
		err := s.pinned(readCtx, s.readers, func(v *View) error {
			for {
				row, err := v.Next(after)
				if err == io.EOF || err == nil && (row.Space != Event || row.Owner != after.Owner) {
					changed = v.changed
					return nil
				}
				if err != nil {
					return err
				}
				more, err := deliver(v.Context(), v, row)
				if err != nil {
					return err
				}
				after = row.Key
				if !more {
					stopped = true
					return nil
				}
			}
		})
		expired := readCtx.Err() == context.DeadlineExceeded
		cancel()
		s.release(response, streamBytes)
		if expired && errors.Is(err, context.DeadlineExceeded) {
			if stopped {
				return after, nil
			}
			continue
		}
		if err != nil || changed == nil {
			return after, err
		}
		select {
		case <-ctx.Done():
			return after, ctx.Err()
		case <-changed:
		}
	}
}

func nextRecord(ctx context.Context, db statements, gen int64, after Key) (Record, int64, error) {
	if gen < 0 {
		return (directory{ctx, db, gen, primary}).record(after, true, false)
	}
	row := db.QueryRowContext(ctx, `SELECT k,attr,object,size,digest FROM facts LEFT JOIN objects ON object=id
        WHERE gen=? AND k>? ORDER BY k LIMIT 1`, gen, after.bytes())
	return scan(row)
}

func scan(row *sql.Row) (Record, int64, error) {
	var r Record
	var id int64
	var key, digest []byte
	err := row.Scan(&key, &r.Attribute, &id, &r.Size, &digest)
	if errors.Is(err, sql.ErrNoRows) {
		return r, 0, io.EOF
	}
	if err != nil {
		return r, 0, err
	}
	n, err := binary.Decode(key, binary.BigEndian, &r.Key)
	if err != nil || n != len(key) || !valid(r.Key, r.Attribute) || r.Size < 0 || len(digest) != 32 {
		return r, 0, ErrCorrupt
	}
	r.Digest = [32]byte(digest)
	return r, id, nil
}

// Next returns one metadata record after a stable exclusive cursor.
// In particular events resume by (sequence, ordinal) within a commit.
func (v *View) Next(after Key) (Record, error) {
	r, _, err := nextRecord(v.ctx, v.sql(), v.gen.id, after)
	return v.meterRecord(r, err)
}

func (v *View) meterRecord(r Record, err error) (Record, error) {
	if v.meter != nil && err == nil {
		v.meter.Records.Add(1)
		if r.Space == v.meter.Space {
			v.meter.SpaceRecords.Add(1)
		}
	}
	return r, err
}

// Copy streams the logical value. A consumer must discard partial output
// on error, including a digest failure at the end of a record.
// In a command only one-page control facts admit an atomic copy. Bulk
// values must use a reducer with a durable cursor. Enforce this below
// every consumer, including the typed-column helpers.
func (v *View) Copy(k Key, dst io.Writer) error {
	return v.copyPages(k, dst, nil, 1)
}

// CopyStructured is for bounded protocol records, including a complete
// evidence upload and its machine envelope. Reserve the entire transfer
// on the step's shared meter before reading the first page. Variable
// length projections use Reduce with a persistent scan instead.
func (v *View) CopyStructured(k Key, dst io.Writer) error {
	return v.copyPages(k, dst, nil, StepPages)
}

// ValueScan binds every prefix to the same immutable object in the same
// private generation. Rechecking only the final page digest would permit
// a replacement with an identical prefix and different suffix.
type ValueScan struct {
	Record             Record
	Generation, Object int64
	Offset             int64
	Hash               digestState
}

// StringScan retains only bounded top-level metadata. A bundled file can
// occupy arbitrarily many pages inside one string.
type StringScan struct {
	ValueScan
	Depth                 uint32
	Quoted, Escape, Value bool
	Length                uint16
	Token                 [2 + 6*64]byte
	Field, Matches        uint8
	Meta                  [1024]byte
	Used                  uint16
	StringHash            digestState
}

// MatchStrings compares up to eight named string fields in a stored JSON
// object. Bit i corresponds to fields[i]. Never expose a partial match.
func (v *View) MatchStrings(k Key, scan *StringScan, fields ...[2]string) (uint8, bool, error) {
	if len(fields) > 8 {
		return 0, false, ErrBase
	}
	dst := stringMatcher{scan, fields}
	if err := v.copyValue(k, &dst, &scan.ValueScan); err != nil {
		return 0, false, err
	}
	if scan.Offset != 0 {
		return 0, false, nil
	}
	if scan.Quoted || scan.Depth != 0 {
		return 0, false, ErrCorrupt
	}
	matches := scan.Matches
	*scan = StringScan{}
	return matches, true, nil
}

type stringMatcher struct {
	*StringScan
	fields [][2]string
}

// Rows are already encoded JSON. Skip nested objects and unselected
// strings lexically, including escapes split across a checkpoint. Only
// complete, bounded keys and selected values go to the JSON decoder.
func (m *stringMatcher) Write(p []byte) (int, error) {
	for _, ch := range p {
		if m.Quoted {
			if m.Depth == 1 && (!m.Value || m.Field != 0) && int(m.Length) <= len(m.Token) {
				if int(m.Length) < len(m.Token) {
					m.Token[m.Length] = ch
				}
				m.Length++ // saturate one past capacity: a prefix can never match
			}
			switch {
			case m.Escape:
				m.Escape = false
			case ch == '\\':
				m.Escape = true
			case ch == '"':
				m.Quoted = false
				if m.Depth == 1 && m.Length > 1 {
					if err := m.compare(); err != nil {
						return 0, err
					}
				}
			}
			continue
		}
		switch ch {
		case '{', '[':
			m.Depth++
		case '}', ']':
			if m.Depth == 0 {
				return 0, ErrCorrupt
			}
			m.Depth--
		case ':', ',':
			if m.Depth == 1 {
				m.Value = ch == ':'
			}
		case '"':
			m.Quoted = true
			m.Length = 1
			m.Token[0] = ch
		}
	}
	return len(p), nil
}

func (m *stringMatcher) compare() error {
	var token string
	if int(m.Length) <= len(m.Token) {
		if err := json.Unmarshal(m.Token[:m.Length], &token); err != nil {
			return ErrCorrupt
		}
	}
	if !m.Value {
		m.Field = 0
		for i, f := range m.fields {
			if strings.EqualFold(token, f[0]) {
				m.Field = 1 << i
				m.Matches &^= m.Field
			}
		}
		return nil
	}
	for i, f := range m.fields {
		if m.Field == 1<<i && token == f[1] {
			m.Matches |= m.Field
		}
	}
	return nil
}

type inputMatch struct {
	want      []byte
	different bool
}

func (m *inputMatch) Write(p []byte) (int, error) {
	if !bytes.HasPrefix(m.want, p) {
		m.different = true
	} else {
		m.want = m.want[len(p):]
	}
	return len(p), nil
}

// EqualInput exposes one bit, never the value. Literal keys are limited
// by the command's input field budget. Larger comparisons use Compare.
func (v *View) EqualInput(key Key, input []byte) (bool, error) {
	m := inputMatch{want: input}
	if v.step == nil || len(input) <= PageSize {
		err := v.Copy(key, &m)
		return !m.different && len(m.want) == 0, err
	}
	if len(input) > 32*PageSize {
		return false, ErrBase
	}
	var scan ValueScan
	if err := v.copyValue(key, &m, &scan); err != nil {
		return false, err
	}
	if scan.Offset != 0 {
		return false, busy("scan exceeds one step")
	}
	return !m.different && len(m.want) == 0, nil
}

// Compare walks two immutable values in lockstep. Even a long common
// prefix or an index collision consumes at most one pair of pages per call.
func (v *View) Compare(left, right Key, c *Cursor) (int, bool, error) {
	var a, b bytes.Buffer
	if err := v.copyPages(left, &a, &c.Pair[0], 1); err != nil {
		return 0, false, err
	}
	if err := v.copyPages(right, &b, &c.Pair[1], 1); err != nil {
		return 0, false, err
	}
	order := bytes.Compare(a.Bytes(), b.Bytes())
	if order == 0 && c.Pair[0].Offset != 0 && c.Pair[1].Offset != 0 {
		return 0, false, nil
	}
	if order == 0 {
		order = cmp.Compare(c.Pair[0].Offset, c.Pair[1].Offset)
	}
	c.Pair = [2]ValueScan{}
	return order, true, nil
}

// Reduce delivers a verified prefix to checkpointable reducers. The
// caller publishes its result only after consuming the last page.
func (v *View) Reduce(k Key, dst io.Writer, scan *ValueScan) (bool, error) {
	err := v.copyPages(k, dst, scan, 8)
	return err == nil && scan.Offset == 0, err
}

func (v *View) copyValue(k Key, dst io.Writer, partial *ValueScan) error {
	return v.copyPages(k, dst, partial, 32)
}

func (v *View) lookup(k Key) (Record, int64, error) {
	if v.gen.id < 0 && k.Space != Work {
		r, id, err := (directory{v.ctx, v.sql(), v.gen.id, primary}).record(k, false, false)
		if err == nil && r.Key != k {
			return Record{}, 0, io.EOF
		}
		return r, id, err
	}
	row := v.sql().QueryRowContext(v.ctx, `SELECT k,attr,object,size,digest FROM facts LEFT JOIN objects ON object=id
        WHERE gen=? AND k=?`, v.gen.id, k.bytes())
	return scan(row)
}

func (v *View) copyPages(k Key, dst io.Writer, partial *ValueScan, pages int64) error {
	r, id, err := v.lookup(k)
	if errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: space %d owner %d seq %d ordinal %d", ErrMissing, k.Space, k.Owner, k.Seq, k.Ordinal)
	}
	if err != nil {
		return err
	}
	if v.step != nil && partial == nil && r.Size > pages*PageSize {
		return ErrBase
	}
	var state digestState
	var offset int64
	end := r.Size
	if partial != nil {
		offset, state = partial.Offset, partial.Hash
		if offset != 0 && (partial.Record != r || partial.Generation != v.gen.id || partial.Object != id) {
			return ErrCorrupt
		}
		if v.step != nil {
			end = min(end, offset+min(v.step.pages, pages)*PageSize)
		} else {
			end = min(end, offset+PageSize)
		}
	}
	if end == offset && offset < r.Size {
		return busy("value exceeds one step")
	}
	if err := v.step.charge(end-offset, false); err != nil {
		return err
	}
	h, err := state.resume()
	if err != nil {
		return err
	}
	// SQLite and database/sql each allocate a copy of every blob. On a
	// single Go execution thread this loop can outpace concurrent GC.
	// Give it a turn after each read reservation's worth of data, once
	// SQLite has released the row.
	yield := v.step == nil && v.seed == nil && end-offset > streamBytes && runtime.GOMAXPROCS(0) == 1
	for offset < end {
		var page []byte
		err := v.sql().QueryRowContext(v.ctx, "SELECT data FROM pages WHERE object=? AND n=?", id, offset/PageSize).Scan(&page)
		if err != nil {
			return err
		}
		if int64(len(page)) != min(r.Size-offset, PageSize) {
			return ErrCorrupt
		}
		if v.meter != nil {
			if v.step == nil || v.step.readOnly {
				v.meter.Pages.Add(1)
				v.meter.Bytes.Add(int64(len(page)))
			}
			if k.Space == v.meter.Space {
				v.meter.SpacePages.Add(1)
			}
		}
		h.Write(page)
		if err := write(dst, page); err != nil {
			return err
		}
		offset += int64(len(page))
		if yield && offset < end && offset%streamBytes == 0 {
			runtime.Gosched()
		}
	}
	if partial != nil {
		if offset < r.Size {
			partial.Record, partial.Generation, partial.Object = r, v.gen.id, id
			partial.Offset = offset
			return partial.Hash.save(h)
		}
		partial.Record, partial.Generation, partial.Object = Record{}, 0, 0
		partial.Offset, partial.Hash = 0, digestState{}
	}
	if r.Digest != [32]byte(h.Sum(nil)) {
		return ErrCorrupt
	}
	return v.ctx.Err()
}

func write(dst io.Writer, data []byte) error {
	n, err := dst.Write(data)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}

// Collect first unlinks retired roots, then deletes unreferenced content.
// Each step is independently durable, so interrupted work is rediscovered
// by the same queries on restart. A new pin can only name the active root.
func (s *Store) Collect(ctx context.Context) error {
	if !s.writer.TryLock() {
		return busy("writer busy")
	}
	defer s.writer.Unlock()
	ctx = uninterrupted(ctx)
	if !s.reserve(preparation, workBytes, false) {
		return busy("preparation pool full")
	}
	defer s.release(preparation, workBytes)
	s.mu.Lock()
	keep := []any{s.head.id}
	for id := range s.pins {
		keep = append(keep, id)
	}
	s.mu.Unlock()
	query := "SELECT id FROM generations WHERE id NOT IN (?" + strings.Repeat(",?", len(keep)-1) + ")"
	var hasIndex bool
	if err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='indexed')").Scan(&hasIndex); err != nil {
		return err
	}
	var hasWork bool
	if err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='private_work')").Scan(&hasWork); err != nil {
		return err
	}
	if hasWork {
		query += " AND id NOT IN (SELECT gen FROM private_work UNION SELECT base FROM private_work)"
	}
	query += " LIMIT 1"
	for {
		var id int64
		err := s.db.QueryRowContext(ctx, query, keep...).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return err
		}
		if hasIndex {
			if err := s.removeIndex(ctx, id); err != nil {
				return err
			}
		}
		if err := s.remove(ctx, id, "DELETE FROM facts WHERE rowid IN (SELECT rowid FROM facts WHERE gen=? LIMIT 64)", "DELETE FROM generations WHERE id=?"); err != nil {
			return err
		}
	}
	liveQuery := "SELECT id,EXISTS(SELECT 1 FROM facts WHERE object=objects.id)"
	if hasWork {
		liveQuery += " OR EXISTS(SELECT 1 FROM private_work WHERE building=objects.id)"
	}
	if hasIndex {
		defer s.db.Exec("DROP TABLE IF EXISTS temp.index_marks")
		if err := s.markIndex(ctx); err != nil {
			return err
		}
		liveQuery += " OR EXISTS(SELECT 1 FROM index_marks WHERE object=objects.id)"
	}
	liveQuery += " FROM objects WHERE id>? ORDER BY id LIMIT 1"
	var id int64
	for {
		var live bool
		err := s.db.QueryRowContext(ctx, liveQuery, id).Scan(&id, &live)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if live {
			continue
		}
		// An interrupted sweep must never offer a partially deleted
		// object to a subsequent comparison.
		if _, err := s.db.ExecContext(ctx, "UPDATE objects SET bucket=NULL WHERE id=?", id); err != nil {
			return err
		}
		if err := s.remove(ctx, id, "DELETE FROM pages WHERE rowid IN (SELECT rowid FROM pages WHERE object=? LIMIT 16)", "DELETE FROM objects WHERE id=?"); err != nil {
			return err
		}
	}
}

func (s *Store) remove(ctx context.Context, id int64, children, parent string) error {
	if err := s.removeChildren(ctx, id, children); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, parent, id)
	return err
}

func (s *Store) removeChildren(ctx context.Context, id int64, children string) error {
	for {
		result, err := s.db.ExecContext(ctx, children, id)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
	}
}

// ReadMetadata decodes a flat object with one potentially very large
// string. Replace that field with "" and return its incremental hash to
// the caller only after verifying the entire immutable value.
func (v *View) ReadMetadata(k Key, scan *StringScan, field string, out any) (hash.Hash, bool, error) {
	h, err := scan.StringHash.resume()
	if err != nil {
		return nil, false, err
	}
	m := metadataReader{StringScan: scan, field: field, h: h}
	if err := v.copyValue(k, &m, &scan.ValueScan); err != nil {
		return nil, false, err
	}
	if scan.Offset != 0 {
		return nil, false, scan.StringHash.save(h)
	}
	if scan.Quoted || json.Unmarshal(scan.Meta[:scan.Used], out) != nil {
		return nil, false, ErrCorrupt
	}
	*scan = StringScan{}
	return h, true, nil
}

type metadataReader struct {
	*StringScan
	field string
	h     hash.Hash
}

func (m *metadataReader) Write(p []byte) (int, error) {
	for _, ch := range p {
		if m.Quoted && m.Value && m.Field != 0 {
			if !m.Escape && ch == '"' {
				if err := m.flush(true); err != nil {
					return 0, err
				}
				m.Field = 0
			} else {
				m.Token[m.Length] = ch
				m.Length++
				m.Escape = !m.Escape && ch == '\\'
				if int(m.Length) == len(m.Token) {
					if err := m.flush(false); err != nil {
						return 0, err
					}
				}
				continue
			}
		}
		if int(m.Used) == len(m.Meta) {
			return 0, ErrCorrupt
		}
		m.Meta[m.Used] = ch
		m.Used++
		if m.Quoted {
			switch {
			case m.Escape:
				m.Escape = false
			case ch == '\\':
				m.Escape = true
			case ch == '"':
				m.Quoted = false
				if !m.Value {
					var key string
					if err := json.Unmarshal(m.Meta[m.Length:m.Used], &key); err != nil {
						return 0, err
					}
					if strings.EqualFold(key, m.field) {
						m.Field = 1
						m.h.Reset()
					}
				}
			}
			continue
		}
		switch ch {
		case ':', ',':
			m.Value = ch == ':'
		case '"':
			m.Quoted = true
			m.Length = m.Used - 1
			if m.Value {
				m.Length = 0
			}
		}
	}
	return len(p), nil
}

// Split only at complete UTF-8 and JSON escape boundaries. Keep a high
// surrogate with the following escape, even across a durable step.
func (m *metadataReader) flush(last bool) error {
	raw := m.Token[:m.Length]
	if !last {
		end, _ := stringPrefix(raw)
		if end == 0 {
			return ErrCorrupt
		}
		raw = raw[:end]
	}
	var token [2 + len(m.Token)]byte
	token[0], token[len(raw)+1] = '"', '"'
	copy(token[1:], raw)
	var value string
	if err := json.Unmarshal(token[:len(raw)+2], &value); err != nil {
		return ErrCorrupt
	}
	io.WriteString(m.h, value)
	m.Length = uint16(copy(m.Token[:], m.Token[len(raw):m.Length]))
	return nil
}

// Reader adapts a verified page stream to a pull parser during seed
// conversion. The caller must consume through EOF before accepting output.
func (v *View) Reader(key Key) io.Reader {
	return &valueReader{v: v, key: key}
}

type valueReader struct {
	v    *View
	key  Key
	buf  bytes.Buffer
	scan ValueScan
	done bool
}

func (r *valueReader) Read(dst []byte) (int, error) {
	// A pull parser cannot checkpoint its private buffer.
	if r.v.step != nil {
		return 0, ErrBase
	}
	if r.buf.Len() == 0 && !r.done {
		if err := r.v.copyValue(r.key, &r.buf, &r.scan); err != nil {
			return 0, err
		}
		r.done = r.scan.Offset == 0
	}
	return r.buf.Read(dst)
}

// AwaitIndex releases the read lock between publications.
func (s *Store) AwaitIndex(ctx context.Context, index uint64) error {
	for {
		s.mu.Lock()
		current, changed := s.head.Index, s.changed
		s.mu.Unlock()
		if current >= index {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}
