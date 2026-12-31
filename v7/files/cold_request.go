package files

import (
	"context"
	"io"
	"os"
	"sync"
	"time"
)

const (
	coldRequestWait  = 3 * time.Second
	coldRequestSlots = 32
)

// A kernel call on a hard mount can outlive its caller. Reserve slots before
// starting those calls and refuse new ones while an abandoned call is stuck.
type coldRequests struct {
	mu      sync.Mutex
	running int
	stalled int
	wait    time.Duration
}

func coldRequest[T any](ctx context.Context, g *coldRequests, work func() T, discard func(T)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	g.mu.Lock()
	if g.stalled > 0 || g.running >= coldRequestSlots {
		g.mu.Unlock()
		return zero, unavailable()
	}
	g.running++
	g.mu.Unlock()
	reply := make(chan T)
	abandoned := make(chan struct{})
	go func() {
		result := work()
		stalled := false
		select {
		case reply <- result:
		case <-abandoned:
			stalled = true
			discard(result)
		}
		g.mu.Lock()
		g.running--
		if stalled {
			g.stalled--
		}
		g.mu.Unlock()
	}()
	deadline, cancel := context.WithTimeout(ctx, g.wait)
	defer cancel()
	select {
	case result := <-reply:
		return result, nil
	case <-deadline.Done():
		g.mu.Lock()
		g.stalled++
		g.mu.Unlock()
		close(abandoned)
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		return zero, unavailable()
	}
}

type coldReadAt struct {
	ctx   context.Context
	calls *coldRequests
	file  io.ReaderAt
}

const coldReadSize = 32 << 10

var coldBuffers = sync.Pool{New: func() any { return new([coldReadSize]byte) }}

func (r coldReadAt) ReadAt(p []byte, offset int64) (int, error) {
	type read struct {
		block *[coldReadSize]byte
		n     int
		err   error
	}
	var total int
	for len(p) > 0 {
		got, err := coldRequest(r.ctx, r.calls, func() read {
			block := coldBuffers.Get().(*[coldReadSize]byte)
			n, err := r.file.ReadAt(block[:min(coldReadSize, len(p))], offset)
			return read{block, n, err}
		}, func(r read) { coldBuffers.Put(r.block) })
		if err != nil {
			return total, err
		}
		copy(p, got.block[:got.n])
		coldBuffers.Put(got.block)
		total += got.n
		if got.err != nil {
			if got.err != io.EOF {
				return total, unavailable()
			}
			return total, got.err
		}
		p, offset = p[got.n:], offset+int64(got.n)
	}
	return total, nil
}

// The section reader keeps seeking in memory. The separate read buffer lets
// the handler return even when the abandoned call still has a buffer in use.
type coldFile struct {
	*io.SectionReader
	file *os.File
}

func (f coldFile) Close() error { return f.file.Close() }
