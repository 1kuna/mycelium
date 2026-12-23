//go:build !windows

package follow

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"mycelium/v7/body"
	"mycelium/v7/contract"
)

// call is one try at a typed command, as the process that keeps it sees it.
type call struct {
	d    *Donor
	p    Plan
	turn int
	out  *io.PipeWriter
	enc  *gob.Encoder
	sent chan error  // when all output has arrived
	done atomic.Bool // its result is on its way, so nothing more will be typed for it
}

// answerTo asks the waiting command to begin. native means it runs there itself.
func answerTo(ctx context.Context, p Plan, native bool) (*call, begun, error) {
	c := &call{d: Open(p.Donor), p: p}
	var b begun
	ctx, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	for wait := 100 * time.Millisecond; ; wait = min(wait*2, 5*time.Second) {
		err := c.d.call(ctx, routeBegin, beginAsk{p.Machine, native}, &b)
		if err == nil {
			break
		}
		if ctx.Err() != nil || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, contract.ErrIdentity) { // its machine is there and it is not
			return nil, b, gone("the command stopped waiting: " + err.Error())
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
	if b.No != "" {
		return nil, b, gone(b.No)
	}
	c.turn = b.Turn
	return c, b, nil
}

// wants is the command, for getting ready before it begins.
func (d *Donor) wants(ctx context.Context) (c body.Child, err error) {
	return c, d.call(ctx, routeWants, true, &c)
}

// gone ends the job: nobody waits for its result.
func gone(why string) error {
	return &contract.CauseError{Cause: contract.Cause{Operation: "typed", Class: "job", Code: "typed_gone", Reason: why}}
}

// stream posts what is written to the returned pipe.
func (c *call) stream(route string) (*io.PipeWriter, *gob.Encoder, chan error, *string) {
	r, w := io.Pipe()
	done, said := make(chan error, 1), new(string)
	go func() {
		q, err := http.NewRequest(http.MethodPost, "https://"+c.d.Body.URL+route, r)
		if err == nil {
			q.Header.Set("Authorization", "Bearer "+c.d.Body.Key)
			q.Header.Set("X-Machine", c.p.Machine)
			var resp *http.Response
			if resp, err = c.d.http.Do(q); err == nil {
				if resp.StatusCode != http.StatusOK {
					err = errors.New("the waiting command answered " + resp.Status)
				} else if route == routeEnd {
					err = gob.NewDecoder(resp.Body).Decode(said)
				}
				resp.Body.Close()
			}
		}
		r.CloseWithError(cmpErr(err, io.ErrClosedPipe))
		done <- err
	}()
	enc := gob.NewEncoder(w)
	_ = enc.Encode(turnOf{Turn: c.turn})
	return w, enc, done, said
}

func cmpErr(a, b error) error {
	if a != nil {
		return a
	}
	return b
}

// open starts passing output one way and what is typed the other.
func (c *call) open(ctx context.Context, give func(order), lost func(error)) {
	c.out, c.enc, c.sent, _ = c.stream(routeOutput)
	go func() {
		var q bytes.Buffer
		_ = gob.NewEncoder(&q).Encode(turnOf{Turn: c.turn})
		resp, err := c.d.post(ctx, routeInput, &q)
		if err != nil {
			lost(err)
			return
		}
		defer resp.Body.Close()
		for in := gob.NewDecoder(resp.Body); ; {
			var o order
			if err := in.Decode(&o); err != nil {
				if ctx.Err() == nil && !c.done.Load() {
					lost(errors.New("the waiting command let go: " + err.Error()))
				}
				return
			}
			give(o)
		}
	}()
}

func (c *call) print(o body.Out) error { return c.enc.Encode(o) }

// flush waits until everything printed has arrived.
func (c *call) flush() error {
	c.out.Close()
	return <-c.sent
}

// here waits while the command runs where it was typed, on this machine, and
// stands in for it with the worker.
func (k *keeper) here() (int, error) {
	c, _, err := answerTo(context.Background(), k.p, true)
	if err != nil {
		return 0, err
	}
	k.mu.Lock()
	k.send = func(o order) {
		_ = c.d.call(context.Background(), routeSignal, turnOf{c.turn, o.N}, nil)
	}
	k.mu.Unlock()
	resp, err := c.d.post(context.Background(), routeWatch, http.NoBody)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	fmt.Println("runs where it was typed, so its output is there")
	for in := gob.NewDecoder(resp.Body); ; {
		var w watched
		if err := in.Decode(&w); err != nil {
			fmt.Fprintln(os.Stderr, "myce: the terminal it was typed in is gone")
			return 128 + int(syscall.SIGHUP), nil
		}
		k.tell(func(u *use) { u.RAM, u.CPU, u.Card = max(u.RAM, w.Use.RAM), w.Use.CPU, max(u.Card, w.Use.Card) })
		if e := w.End; e != nil {
			return e.Code, nil
		}
	}
}

// typedPlan asks the queue where the command waits.
func (l *Lane) typedPlan(ctx context.Context, t *contract.Typed) (contract.Body, error) {
	var b contract.Body
	for wait := 200 * time.Millisecond; ; wait *= 2 { // a restarted queue hears of it again soon
		err := l.Call(ctx, http.MethodPost, "/api/workers/donor", contract.DonorAsk{Machine: l.Machine, Call: t.Call}, &b)
		var api *contract.APIError
		if err == nil {
			return b, nil
		}
		if !errors.As(err, &api) || api.Code != "no_donor" || wait > 4*time.Second {
			if errors.As(err, &api) && api.Code == "no_donor" {
				err = gone("nobody waits for this command any more")
			}
			return b, err
		}
		select {
		case <-ctx.Done():
			return b, context.Cause(ctx)
		case <-time.After(wait):
		}
	}
}
