package install

import (
	"context"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// FollowQueue returns a transport to the installed queue that finds it again
// when its address changes, as home routers make it do. Only the queue with
// this pin counts, so an announcement grants nothing, and only the original,
// so a copy of its folder can't take its computers. The new address is saved
// for the next start and for the commands run here.
func FollowQueue(config, queue, pin string) *http.Transport {
	t := contract.PinnedTransport(pin)
	u, err := url.Parse(queue)
	if err != nil || u.Scheme != "https" {
		return t
	}
	f := &follower{home: u.Host, at: u.Host, dial: t.DialContext, probe: func(ctx context.Context, origin string) bool {
		return isQueueAt(ctx, origin, pin)
	}, original: func(ctx context.Context, origin string) bool {
		return isOriginalAt(ctx, origin, pin)
	}, moved: func(origin string) {
		log.Printf("the queue is now at %s", origin)
		if err := saveQueueAddress(config, origin); err != nil {
			log.Printf("its new address isn't saved: %v", err)
		}
	}}
	t.DialContext = f.DialContext
	return t
}

type follower struct {
	home  string // the address requests name
	dial  func(context.Context, string, string) (net.Conn, error)
	moved func(origin string)
	probe func(ctx context.Context, origin string) bool // the queue answers there

	original func(ctx context.Context, origin string) bool // and it is no copy

	mu      sync.Mutex
	at      string // where it is now
	looking bool
}

func (f *follower) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	if addr != f.home {
		return f.dial(ctx, network, addr)
	}
	f.mu.Lock()
	at := f.at
	f.mu.Unlock()
	c, err := f.dial(ctx, network, at)
	if err != nil {
		f.look(at)
	}
	return c, err
}

// look searches beside the request, which may be about to give up.
func (f *follower) look(at string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.looking || f.at != at {
		return
	}
	f.looking = true
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), browseFor)
		defer cancel()
		found := ""
		if !f.probe(ctx, "https://"+at) {
			if origins, err := discover(ctx); err == nil {
				for origin := range origins {
					if f.original(ctx, origin) {
						found = origin
						break
					}
				}
			}
		}
		// A queue that only restarted keeps its address, even if it announced
		// another of its own first.
		if found != "" && f.probe(context.Background(), "https://"+at) {
			found = ""
		}
		f.mu.Lock()
		f.looking = false
		if found != "" {
			f.at = strings.TrimPrefix(found, "https://")
		}
		f.mu.Unlock()
		if found != "" {
			f.moved(found)
		}
	}()
}

func isQueueAt(ctx context.Context, origin, pin string) bool {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second) // the rest of the browse is for the others
	defer cancel()
	_, got, err := dialPin(ctx, origin)
	return err == nil && got == pin
}

// isOriginalAt asks the queue there. One too old to say isn't followed.
func isOriginalAt(ctx context.Context, origin, pin string) bool {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	t := contract.PinnedTransport(pin)
	defer t.CloseIdleConnections()
	c, err := client.New(client.Config{Queue: origin, HTTP: &http.Client{Transport: t}})
	if err != nil {
		return false
	}
	var door Door
	return c.Call(ctx, http.MethodGet, RouteDoor, nil, &door) == nil && door.Original
}

func saveQueueAddress(config, origin string) error {
	cfg, err := client.ReadInstalled(config)
	if err != nil {
		return err
	}
	if cfg.JoiningFile != "" {
		j, err := client.ReadJoining(cfg.JoiningFile)
		if err != nil {
			return err
		}
		j.Address = origin
		if err := writeJSON(cfg.JoiningFile, j); err != nil {
			return err
		}
	}
	cfg.Queue = origin
	return writeJSON(config, cfg)
}
