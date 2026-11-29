package myce

import (
	"context"
	"net"
	"net/http"
	"sync"
	"time"
)

// All scoped handlers publish through this fence, including error bodies and
// ServeContent. Keep the owner transport's response path unchanged.
type scopedResponse struct {
	http.ResponseWriter
	scope   *scopedCredential
	mu      sync.Mutex
	started bool
	refused bool // Only the handler goroutine reads or writes this field.
}

func fenceScopedResponse(w http.ResponseWriter, r *http.Request, scope *scopedCredential) (http.ResponseWriter, *http.Request, func()) {
	ctx, cancel := context.WithCancel(r.Context())
	out := &scopedResponse{ResponseWriter: w, scope: scope}
	w.Header().Set("Cache-Control", "no-store")
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-ctx.Done():
			return
		case <-scope.revoked:
		}
		cancel()
		out.mu.Lock()
		started := out.started && !out.refused
		out.mu.Unlock()
		if started {
			// A write can already be blocked on socket backpressure. Abort the
			// socket when available so TLS cannot send a partial record.
			if conn, ok := ctx.Value(queueConnectionKey{}).(net.Conn); ok && r.ProtoMajor < 2 {
				_ = conn.Close()
			} else {
				_ = http.NewResponseController(w).SetWriteDeadline(time.Now())
			}
		}
	}()
	return out, r.WithContext(ctx), func() {
		cancel()
		<-done
		if out.started && !out.refused && out.revoked() {
			panic(http.ErrAbortHandler)
		}
		if !out.started {
			out.WriteHeader(http.StatusOK)
		}
	}
}

func (w *scopedResponse) revoked() bool {
	select {
	case <-w.scope.revoked:
		return true
	default:
		return false
	}
}

func (w *scopedResponse) WriteHeader(status int) {
	w.mu.Lock()
	if w.started {
		w.mu.Unlock()
		return
	}
	w.started = true
	w.refused = w.revoked()
	w.mu.Unlock()
	if w.refused {
		clear(w.Header())
		w.Header().Set("Cache-Control", "no-store")
		respond(w.ResponseWriter, nil, queueAuthenticationRequired())
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.ResponseWriter.WriteHeader(status)
}

func (w *scopedResponse) Write(p []byte) (int, error) {
	if !w.started {
		w.WriteHeader(http.StatusOK)
	}
	if w.refused {
		return 0, queueAuthenticationRequired()
	}
	if w.revoked() {
		panic(http.ErrAbortHandler)
	}
	return w.ResponseWriter.Write(p)
}
