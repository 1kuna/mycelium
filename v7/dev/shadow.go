package dev

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"mycelium/v7/contract"
)

// shadow lets another planner decide on every live snapshot without acting,
// and writes down where it would have done something else.
type shadow struct {
	planner contract.Planner
	path    string

	busy   sync.Mutex // held while it decides; a pass meanwhile goes unwatched
	last   string     // the differences last written
	passes int        // since then
	worst  time.Duration
}

type shadowStart struct {
	Job     string `json:"job"`
	Machine string `json:"machine"`
	Variant int    `json:"variant"`
	Why     string `json:"why,omitempty"`
	Other   string `json:"other,omitempty"` // what the other planner says about this job
}

type shadowStop struct {
	Job   string             `json:"job"`
	For   string             `json:"for,omitempty"`
	Cause contract.StopCause `json:"cause"`
}

type shadowDiff struct {
	Waiting      int           `json:"waiting"`
	Same         int           `json:"same"`                    // starts both make, on the same machine
	LiveStarts   []shadowStart `json:"live_starts,omitempty"`   // only the planner in charge
	ShadowStarts []shadowStart `json:"shadow_starts,omitempty"` // only the shadow
	LiveStops    []shadowStop  `json:"live_stops,omitempty"`
	ShadowStops  []shadowStop  `json:"shadow_stops,omitempty"`
	Trials       int           `json:"trials,omitempty"`
	Failed       string        `json:"failed,omitempty"`
}

// watch runs under the queue's lock, so it only takes the snapshot, which
// nothing changes any more, and decides after.
func (s *shadow) watch(snap contract.Snapshot, live contract.Plan) {
	if !s.busy.TryLock() {
		return
	}
	go func() {
		defer s.busy.Unlock()
		s.decide(snap, live)
	}()
}

func (s *shadow) decide(snap contract.Snapshot, live contract.Plan) {
	began := time.Now()
	diff := s.compare(snap, live)
	s.passes, s.worst = s.passes+1, max(s.worst, time.Since(began))
	body, err := json.Marshal(diff)
	if err != nil || string(body) == s.last {
		return
	}
	line := fmt.Appendf(nil, `{"at":%q,"passes":%d,"worst_ms":%.1f,"diff":%s}`+"\n", snap.Now.Format(time.RFC3339), s.passes, float64(s.worst.Microseconds())/1e3, body)
	if s.write(line) {
		s.last, s.passes, s.worst = string(body), 0, 0
	}
}

func (s *shadow) compare(snap contract.Snapshot, live contract.Plan) (d shadowDiff) {
	defer func() { // a mistake in the shadow must not reach the queue
		if r := recover(); r != nil {
			d = shadowDiff{Failed: fmt.Sprint(r)}
		}
	}()
	own := s.planner.Plan(snap)
	type place struct {
		job, machine string
		variant      int
	}
	only := func(a, b contract.Plan) (out []shadowStart, same int) {
		has := map[place]bool{}
		for _, st := range b.Starts {
			has[place{st.Job, st.Machine, st.Variant}] = true
		}
		for _, st := range a.Starts {
			if has[place{st.Job, st.Machine, st.Variant}] {
				same++
				continue
			}
			r := b.Reasons[st.Job]
			out = append(out, shadowStart{st.Job, st.Machine, st.Variant, st.Why, r.Code + " " + r.Machine + ": " + r.Detail})
		}
		return out, same
	}
	stops := func(p contract.Plan) (out []shadowStop) {
		for _, x := range p.Stops {
			out = append(out, shadowStop{x.Ref.Job, x.For, x.Cause})
		}
		return out
	}
	for _, j := range snap.Jobs {
		if j.State == contract.StateQueued && j.Running == nil {
			d.Waiting++
		}
	}
	d.LiveStarts, d.Same = only(live, own)
	d.ShadowStarts, _ = only(own, live)
	d.LiveStops, d.ShadowStops, d.Trials = stops(live), stops(own), len(own.Trials)
	return d
}

func (s *shadow) write(line []byte) bool {
	// Days of differences fit in this, and it must never fill the queue's disk.
	at, err := os.Stat(s.path)
	if err == nil && at.Size() > 64<<20 {
		err = os.Rename(s.path, s.path+".1")
	}
	if err == nil || errors.Is(err, os.ErrNotExist) {
		var f *os.File
		f, err = os.OpenFile(s.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err == nil {
			_, err = f.Write(line)
			err = errors.Join(err, f.Close())
		}
	}
	if err != nil {
		log.Printf("queue: shadow planner: %v", err)
		return false
	}
	return true
}
