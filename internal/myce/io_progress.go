package myce

import (
	"context"
	"io"
	"syscall"
)

func diskFree(path string) (int64, error) {
	var st syscall.Statfs_t
	e := syscall.Statfs(path, &st)
	return int64(st.Bavail) * int64(st.Bsize), e
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

// Optional byte progress lets staging use its injected clock without imposing
// an aggregate deadline on a transfer that is still making progress.
type ioProgressKey struct{}

func (r contextReader) Read(p []byte) (int, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	n, err := r.reader.Read(p)
	// Observe the actual read error before cancellation can replace the
	// caller's result. Detached staging tails retain this same observer.
	observeStorageContext(r.ctx, err)
	if n > 0 {
		if progress, ok := r.ctx.Value(ioProgressKey{}).(func()); ok {
			progress()
		}
	}
	if e := r.ctx.Err(); e != nil {
		return n, e
	}
	return n, err
}
