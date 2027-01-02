// Package machine keeps a computer given entirely to Mycelium in the state
// it needs to work with nobody at it. One list of items describes that
// state. Setup applies the list and the privileged helper keeps checking it.
package machine

import (
	"context"
	"errors"
	"strings"
	"time"

	"mycelium/v7/contract"
)

const restartHold = "Restarting to apply macOS settings"

func restartHoldID(st contract.HostState) (string, bool) {
	if len(st.Maintenance) == 0 {
		return "", st.Off == restartHold // previous queue release
	}
	for _, h := range st.Maintenance {
		if h.Device == "" && h.Owner == "" && h.Reason == restartHold {
			return h.ID, true
		}
	}
	return "", false
}

func restartHoldAlone(st contract.HostState) bool {
	_, owned := restartHoldID(st)
	return owned && len(st.Maintenance) <= 1 && len(st.Holds) == 0 && len(st.DevicesOff) == 0
}

// ErrRestart is a Check result: the setting is written and takes effect
// when the machine next restarts.
var ErrRestart = errors.New("takes effect at the next restart")

// An advisory describes a limit of the machine that can be shown without
// blocking setup.
type advisory string

func (a advisory) Error() string { return string(a) }

// Item is one part of the wanted state.
type Item struct {
	Name string
	// Check returns nil when the machine is as wanted.
	Check func(context.Context) error
	// Repair is nil when only a person can make the change.
	Repair func(context.Context) error
	// Limit is only for calls that may ignore cancellation. The caller
	// must exit after reconciliation to discard any stuck goroutine.
	Limit time.Duration
	// Person says what someone at the machine must do when Repair can't.
	Person string
	// Pane is the settings page setup opens for the person.
	Pane string
}

type State string

const (
	OK       State = "ok"
	Repaired State = "repaired"
	Restart  State = "restart"
	Person   State = "person"
	Failed   State = "failed"
	Note     State = "note"
)

type Finding struct {
	Name   string `json:"name"`
	State  State  `json:"state"`
	Detail string `json:"detail,omitempty"`
	Person string `json:"person,omitempty"`
	Pane   string `json:"pane,omitempty"`
}

// Reconcile checks every item and repairs what differs. A repair counts
// only when a second check agrees with it.
func Reconcile(ctx context.Context, items []Item) []Finding {
	var out []Finding
	for _, item := range items {
		if item.Limit == 0 {
			out = append(out, reconcileItem(ctx, item))
			continue
		}
		out = append(out, boundedItem(ctx, item))
	}
	return out
}

func boundedItem(ctx context.Context, item Item) Finding {
	ctx, cancel := context.WithTimeout(ctx, item.Limit)
	defer cancel()
	done := make(chan Finding, 1)
	go func() { done <- reconcileItem(ctx, item) }()
	select {
	case f := <-done:
		if ctx.Err() == nil {
			return f
		}
	case <-ctx.Done():
	}
	return Finding{Name: item.Name, State: Failed, Detail: "machine check exceeded its time limit"}
}

func reconcileItem(ctx context.Context, item Item) Finding {
	f := Finding{Name: item.Name, State: OK}
	err := item.Check(ctx)
	if err != nil && ctx.Err() == nil && !errors.Is(err, ErrRestart) && item.Repair != nil {
		if repair := item.Repair(ctx); repair != nil {
			err = repair
		} else if ctx.Err() == nil {
			if err = item.Check(ctx); err == nil {
				f.State = Repaired
			}
		}
	}
	if err != nil {
		var note advisory
		f.Detail, f.State = err.Error(), Failed
		if errors.Is(err, ErrRestart) {
			f.State = Restart
		} else if errors.As(err, &note) {
			f.State = Note
		} else if item.Person != "" {
			f.State, f.Person, f.Pane = Person, item.Person, item.Pane
		}
	}
	return f
}

// Summary is what the fleet's status shows for this machine.
func Summary(findings []Finding) string {
	var parts []string
	for _, f := range findings {
		switch f.State {
		case Person:
			parts = append(parts, "needs a person: "+f.Name+" ("+f.Person+")")
		case Failed, Note:
			parts = append(parts, f.Name+": "+f.Detail)
		case Restart:
			parts = append(parts, f.Name+" waits for a restart")
		}
	}
	if len(parts) == 0 {
		return "current"
	}
	return strings.Join(parts, "; ")
}

func has(findings []Finding, states ...State) bool {
	for _, f := range findings {
		for _, s := range states {
			if f.State == s {
				return true
			}
		}
	}
	return false
}
