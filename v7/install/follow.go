package install

import (
	"context"
	"log"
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
func FollowQueue(config, queue, pin string) http.RoundTripper {
	t := contract.PinnedTransport(pin)
	u, err := url.Parse(queue)
	if err != nil || u.Scheme != "https" {
		return t
	}
	file := ""
	if cfg, err := client.ReadInstalled(config); err == nil {
		file = cfg.JoiningFile
	}
	f := &follower{home: u.Host, at: u.Host, others: func() []string {
		j, _ := client.ReadJoining(file)
		return j.Seats()
	}, probe: func(ctx context.Context, origin string) bool {
		return isQueueAt(ctx, origin, pin)
	}, original: func(ctx context.Context, origin string) bool {
		return isOriginalAt(ctx, origin, pin)
	}, moved: func(origin string) {
		log.Printf("the queue is now at %s", origin)
		if err := saveQueueAddress(config, origin); err != nil {
			log.Printf("its new address isn't saved: %v", err)
		}
	}}
	client.ToSeats(t, f.seats, f.reached)
	if file == "" {
		return t
	}
	return client.NoteSeats(file, t)
}

type follower struct {
	home  string // the address requests name
	moved func(origin string)
	probe func(ctx context.Context, origin string) bool // the queue answers there

	others   func() []string                               // where else it may run
	original func(ctx context.Context, origin string) bool // and it is no copy

	mu      sync.Mutex
	at      string // where it is now
	looking bool
}

// seats lists where the queue may be when a request names its address.
func (f *follower) seats(addr string) []string {
	if addr != f.home {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	seats := []string{f.at}
	for _, seat := range f.others() {
		if seat != f.at {
			seats = append(seats, seat)
		}
	}
	return seats
}

func (f *follower) reached(seat string, err error) {
	f.mu.Lock()
	at := f.at
	if err == nil {
		f.at = seat
	}
	f.mu.Unlock()
	if err != nil {
		f.look(at)
	} else if seat != at { // another machine runs it now
		f.moved("https://" + seat)
	}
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
				found = f.first(ctx, origins)
			} else {
				log.Print("queue discovery could not start")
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

// first asks every origin at once: many a hub announces has no way to it.
func (f *follower) first(ctx context.Context, origins <-chan string) string {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	found, asked := make(chan string, 1), sync.WaitGroup{}
	go func() {
		for origin := range origins {
			asked.Go(func() {
				if f.original(ctx, origin) {
					select {
					case found <- origin:
					default:
					}
				}
			})
		}
		asked.Wait()
		close(found)
	}()
	return <-found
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
		if err := client.EditJoining(cfg.JoiningFile, func(j *client.Joining) bool {
			j.Address = origin
			return true
		}); err != nil {
			return err
		}
	}
	cfg.Queue = origin
	return writeJSON(config, cfg)
}
