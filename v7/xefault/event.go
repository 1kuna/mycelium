// Package xefault reads PCI-scoped Xe kernel events and checks recovered cards.
package xefault

import (
	"context"
	"encoding/json"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
)

type Event struct {
	PCI, GT, Cursor string
	Kind            string
	At              time.Time
}

type Source interface {
	BootID() (string, error)
	Follow(ctx context.Context, since time.Time, cursor string, ready func(), event func(Event)) error
	Check(context.Context, string) error
}

// Keep journal filtering and classification on the same set of driver messages.
const journalPattern = `^xe [[:xdigit:]:.]+: .*([Ee]ngine reset:|Fault response: Unsuccessful|TLB invalidation.*timeout|reset (started|done|failed)|Xe has declared device .* as wedged)`

var header = regexp.MustCompile(`^xe ((?:[[:xdigit:]]{4}):[[:xdigit:]]{2}:[[:xdigit:]]{2}\.[0-7]): \[drm\] (?:\*ERROR\* )?(?:(Tile[0-9]+: GT[0-9]+): )?(.*)`)

func ParseJournal(line []byte) (Event, bool) {
	var row struct {
		Message string `json:"MESSAGE"`
		Cursor  string `json:"__CURSOR"`
		Usec    string `json:"__REALTIME_TIMESTAMP"`
	}
	if json.Unmarshal(line, &row) != nil {
		return Event{}, false
	}
	usec, err := strconv.ParseInt(row.Usec, 10, 64)
	if err != nil || usec <= 0 {
		return Event{}, false
	}
	m := header.FindStringSubmatch(row.Message)
	if m == nil {
		return Event{}, false
	}
	e := Event{PCI: strings.ToLower(m[1]), GT: m[2], Cursor: row.Cursor, At: time.UnixMicro(usec).UTC()}
	switch msg := m[3]; {
	case strings.HasPrefix(msg, "Engine reset:"):
		e.Kind = contract.XPUEngineReset
	case strings.HasPrefix(msg, "Fault response: Unsuccessful"):
		e.Kind = contract.XPUPageFault
	case strings.HasPrefix(msg, "TLB invalidation") && strings.Contains(msg, "timeout"):
		e.Kind = contract.XPUTLBTimeout
	case e.GT != "" && msg == "reset started":
		e.Kind = contract.XPUGTStart
	case e.GT != "" && msg == "reset done":
		e.Kind = contract.XPUGTDone
	case e.GT != "" && strings.HasPrefix(msg, "reset failed ("):
		e.Kind = contract.XPUGTFailed
	case strings.HasPrefix(msg, "CRITICAL: Xe has declared device ") && strings.HasSuffix(msg, " as wedged."):
		e.Kind = contract.XPUWedge
	default:
		return Event{}, false
	}
	return e, true
}

type Attempt struct {
	Ref          contract.AttemptRef
	Devices      []string
	Started, End time.Time
}

// Correlate uses the physical custody window. Xe's GuC ID and failed fault
// response do not identify a Linux PID. A shared-card event with multiple
// candidates cannot be acted on as a job-local fault.
func Correlate(e Event, device string, attempts []Attempt) contract.XPUEvent {
	row := contract.XPUEvent{At: e.At, Kind: e.Kind}
	for _, a := range attempts {
		if !a.Started.IsZero() && !e.At.Before(a.Started) && (a.End.IsZero() || !e.At.After(a.End)) && slices.Contains(a.Devices, device) {
			row.Attempts = append(row.Attempts, a.Ref)
		}
	}
	slices.SortFunc(row.Attempts, func(a, b contract.AttemptRef) int {
		if a.Job != b.Job {
			return strings.Compare(a.Job, b.Job)
		}
		return a.Attempt - b.Attempt
	})
	switch e.Kind {
	case contract.XPUWedge, contract.XPUGTStart, contract.XPUGTDone, contract.XPUGTFailed:
		row.Scope = "card"
	case contract.XPUEngineReset, contract.XPUPageFault:
		row.Scope = "unattributed"
		if len(row.Attempts) == 1 {
			row.Scope = "attempt"
		}
	default:
		row.Scope = "diagnostic"
	}
	return row
}
