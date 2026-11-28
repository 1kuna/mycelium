package myce

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// DevWorkerTrace retains recent control traffic in memory for a dev fixture
// to print on failure. It records neither request bodies nor worker credentials.
type DevWorkerTrace struct {
	requests atomic.Uint64
	mu       sync.Mutex
	total    int
	events   [256]devWorkerTraceEvent
}

type devWorkerTraceEvent struct {
	at    time.Time
	id    uint64
	stage string
}

type devWorkerRequest struct {
	trace *DevWorkerTrace
	id    uint64
}

type devWorkerRequestKey struct{}

const devWorkerTraceHeader = "X-Myce-Dev-Worker-Trace"

func (d *DevWorkerTrace) record(id uint64, stage string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.events[d.total%len(d.events)] = devWorkerTraceEvent{time.Now(), id, stage}
	d.total++
}

func (d *DevWorkerTrace) String() string {
	d.mu.Lock()
	events, total := d.events, d.total
	d.mu.Unlock()
	var out strings.Builder
	first := max(0, total-len(events))
	if first > 0 {
		fmt.Fprintf(&out, "omitted %d earlier spans\n", first)
	}
	for i := first; i < total; i++ {
		event := events[i%len(events)]
		fmt.Fprintf(&out, "%s #%d %s\n", event.at.UTC().Format(time.RFC3339Nano), event.id, event.stage)
	}
	return out.String()
}

func devWorkerRoute(path string) string {
	if strings.HasPrefix(path, "/api/workers/") && strings.Contains(path, "/events?") {
		return "events"
	}
	switch path {
	case "/api/workers/checkin", "/api/workers/launch", "/api/workers/started",
		"/api/workers/native-custody", "/api/workers/complete":
		return strings.TrimPrefix(path, "/api/workers/")
	}
	return ""
}

func (d *DevWorkerTrace) begin(ctx context.Context, path string, input any) (context.Context, func()) {
	route := devWorkerRoute(path)
	if route == "" {
		return ctx, func() {}
	}
	id := d.requests.Add(1)
	d.record(id, "client call "+route)
	if result, ok := input.(Result); ok && route == "complete" {
		d.record(id, fmt.Sprintf("result attempt=%d release_only=%t release_pending=%t interrupted=%t forced=%t success=%t",
			result.Attempt, result.ReleaseOnly, result.ReleasePending, result.Interrupted, result.Forced, result.Success))
	}
	record := func(stage string) { d.record(id, stage) }
	ctx = context.WithValue(ctx, devWorkerRequestKey{}, devWorkerRequest{d, id})
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn: func(string) { record("get connection") },
		GotConn: func(httptrace.GotConnInfo) { record("got connection") },
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err != nil {
				record("request write failed")
			} else {
				record("request written")
			}
		},
		GotFirstResponseByte: func() { record("first response byte") },
	})
	return ctx, func() { record("client returned") }
}

func (d *DevWorkerTrace) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseUint(r.Header.Get(devWorkerTraceHeader), 10, 64)
		if err != nil || id == 0 {
			next.ServeHTTP(w, r)
			return
		}
		d.record(id, "server arrived")
		defer d.record(id, "server returned")
		ctx := context.WithValue(r.Context(), devWorkerRequestKey{}, devWorkerRequest{d, id})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func devWorkerStage(ctx context.Context, stage string) {
	if request, ok := ctx.Value(devWorkerRequestKey{}).(devWorkerRequest); ok {
		request.trace.record(request.id, stage)
	}
}
