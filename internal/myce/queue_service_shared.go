package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"time"
)

type queueServiceListeners struct {
	address, discoveryListen, identityDir, serviceConfig, db, notifySocket string
	discovery                                                              bool
	out, errOut                                                            io.Writer
}

// serveSharedQueueMember runs `myce queue --shared-authority` on the queue's
// usual listeners. Requests reach whichever member holds the coordinator turn.
// With discovery on, the member serves the pinned joining endpoint with the
// identity in its identity directory; copy the fleet's identity there first so
// that existing invitations verify against every member.
func serveSharedQueueMember(ctx context.Context, cfg SharedQueueMemberConfig, l queueServiceListeners) error {
	member, err := OpenSharedQueueMember(ctx, cfg)
	if err != nil {
		return err
	}
	defer member.Close()
	listener, err := listenWithRetry(ctx, l.address, net.Listen, RealClock{}, startupPause, log.Printf)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}
	defer listener.Close()
	errs := make(chan error, 2)
	var servers []*http.Server
	if l.discovery {
		joining, joiningErrs, closeJoining, err := l.serveJoining(ctx, listener.Addr(), func(string) http.Handler {
			return member
		})
		if errors.Is(err, context.Canceled) {
			return nil
		}
		if err != nil {
			return err
		}
		defer closeJoining()
		servers = append(servers, joining)
		go func() { errs <- <-joiningErrs }()
	}
	server := &http.Server{Handler: member, ReadHeaderTimeout: 5 * time.Second, ConnContext: QueueConnectionContext}
	servers = append(servers, server)
	go func() { errs <- server.Serve(listener) }()
	loopCtx, stopLoop := context.WithCancel(ctx)
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		member.Run(loopCtx)
	}()
	fmt.Fprintf(l.out, "Mycelium queue member: http://%s\n", listener.Addr())
	// Ready means listening. Requests return 503 until a member coordinates.
	if err = notifyQueueReady(l.notifySocket); err == nil {
		select {
		case <-ctx.Done():
		case err = <-errs:
		}
	}
	stopLoop()
	<-loopDone
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, s := range servers {
		err = errors.Join(err, s.Shutdown(shutdown))
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// serveJoining uses the same pinned identity, service port and discovery
// advertisement for a local queue and for each shared member.
func (l queueServiceListeners) serveJoining(ctx context.Context, address net.Addr, handler func(string) http.Handler) (*http.Server, <-chan error, func(), error) {
	dir := l.identityDir
	if dir == "" {
		dir = l.db + ".joining"
	}
	identity, err := LoadJoiningIdentity(dir)
	if err != nil {
		return nil, nil, nil, err
	}
	listener, err := ListenJoining(address, l.discoveryListen, l.serviceConfig, dir, func(bind string) (net.Listener, error) {
		return listenWithRetry(ctx, bind, net.Listen, RealClock{}, startupPause, log.Printf)
	}, log.Printf)
	if err != nil {
		return nil, nil, nil, err
	}
	server, errs, err := ServeJoining(listener, handler(identity.Fingerprint()), identity)
	if err != nil {
		listener.Close()
		return nil, nil, nil, err
	}
	withdraw, err := AdvertiseJoining(listener.Addr(), identity.Fingerprint())
	if err != nil {
		fmt.Fprintln(l.errOut, "Discovery unavailable; use a saved HTTPS joining address")
	}
	fmt.Fprintf(l.out, "Mycelium joining: https://%s\n", listener.Addr())
	return server, errs, func() {
		if withdraw != nil {
			withdraw()
		}
		server.Close()
		listener.Close()
	}, nil
}
