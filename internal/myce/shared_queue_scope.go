package myce

import (
	"context"
	"net/http"
	"net/url"
	"time"
)

const sharedCredentialWatchPath = "/api/shared-queue/credential-watch"

// Only the coordinator and a live grant can open the watch for this turn.
// Closing the empty stream revokes the follower's ability to publish, even if
// the data stream has already delivered bytes to a blocked follower write.
func (l *sharedQueueLeader) serveCredentialWatch(w http.ResponseWriter, r *http.Request, handover string) {
	token, ok := scopedBearer(r)
	if !ok {
		respond(w, nil, queueAuthenticationRequired())
		return
	}
	scope := l.queue.scopedCredentials.authenticate(token)
	if scope == nil {
		respond(w, nil, queueAuthenticationRequired())
		return
	}
	select {
	case <-scope.revoked:
		respond(w, nil, queueAuthenticationRequired())
		return
	case <-l.queue.shutdownContext.Done():
		respond(w, nil, queueStopping())
		return
	default:
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set(sharedTurnHeader, handover)
	if err := http.NewResponseController(w).Flush(); err != nil {
		return
	}
	select {
	case <-r.Context().Done():
	case <-scope.revoked:
	case <-l.queue.shutdownContext.Done():
	}
}

func (m *sharedQueueMember) guardScopedForward(w http.ResponseWriter, r *http.Request, target *url.URL, handover string) (http.ResponseWriter, *http.Request, func(), error) {
	// Bound work before the coordinator has verified this candidate. Release
	// the slot once the authenticated watch opens, before streaming any data.
	select {
	case m.scopedRouteSlot <- struct{}{}:
		defer func() { <-m.scopedRouteSlot }()
	default:
		return w, r, nil, queueStoppingBecause("scoped_routing_busy")
	}
	watchCtx, cancel := context.WithCancel(r.Context())
	watchURL := *target
	watchURL.Path = sharedCredentialWatchPath
	watch, err := http.NewRequestWithContext(watchCtx, http.MethodGet, watchURL.String(), nil)
	if err != nil {
		cancel()
		return w, r, nil, queueStoppingBecause("scoped_watch_unavailable")
	}
	watch.Header.Set("Authorization", r.Header.Get("Authorization"))
	watch.Header.Set(sharedProxyHeader, handover)
	timer := time.AfterFunc(m.timeout, cancel) // Bound only the peer transport handshake.
	reply, err := m.cfg.peerTransport.RoundTrip(watch)
	timely := timer.Stop()
	if err != nil || !timely || reply == nil || reply.StatusCode != http.StatusOK || reply.Header.Get(sharedTurnHeader) != handover {
		cancel()
		if reply != nil {
			_ = reply.Body.Close()
			if reply.StatusCode == http.StatusUnauthorized {
				return w, r, nil, queueAuthenticationRequired()
			}
		}
		return w, r, nil, queueStoppingBecause("scoped_watch_unavailable")
	}

	scope := &scopedCredential{revoked: make(chan struct{})}
	w, r, finish := fenceScopedResponse(w, r, scope)
	done := make(chan struct{})
	go func() {
		defer close(done)
		var event [1]byte
		_, _ = reply.Body.Read(event[:])
		// EOF, malformed data and transport loss all end this authorization.
		if watchCtx.Err() == nil {
			close(scope.revoked)
		}
	}()
	return w, r, func() {
		cancel()
		_ = reply.Body.Close()
		<-done
		finish()
	}, nil
}
