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
	PCI, GT string
	Kind    string
	At      time.Time
	Tick    uint64 // journal monotonic time within the current boot, in microseconds
}

type Source interface {
	BootID() (string, error)
	Follow(ctx context.Context, boot string, ready func(), event func(Event)) error
	Check(context.Context, string) error
}

const KernelLoss = "kernel_journal_loss"

// SD_MESSAGE_JOURNAL_MISSED, emitted by journald when /dev/kmsg skips serials.
const journalMissed = "e9bf28e6e834481bb6f48f548ad13606"

var header = regexp.MustCompile(`^xe ((?:[[:xdigit:]]{4}):[[:xdigit:]]{2}:[[:xdigit:]]{2}\.[0-7]): \[drm\] (?:\*ERROR\* )?(?:((?:Tile[0-9]+: )?GT[0-9]+): )?(.*)`)

func ParseJournal(line []byte) (Event, bool) {
	var row struct {
		Message   string `json:"MESSAGE"`
		MessageID string `json:"MESSAGE_ID"`
		Usec      string `json:"__REALTIME_TIMESTAMP"`
		Mono      string `json:"__MONOTONIC_TIMESTAMP"`
	}
	if json.Unmarshal(line, &row) != nil {
		return Event{}, false
	}
	usec, err := strconv.ParseInt(row.Usec, 10, 64)
	if err != nil || usec <= 0 {
		return Event{}, false
	}
	tick, _ := strconv.ParseUint(row.Mono, 10, 64)
	e := Event{At: time.UnixMicro(usec).UTC(), Tick: tick}
	if row.MessageID == journalMissed {
		e.Kind = KernelLoss
		return e, true
	}
	m := header.FindStringSubmatch(row.Message)
	if m == nil {
		return Event{}, false
	}
	e.PCI, e.GT = strings.ToLower(m[1]), m[2]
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

// Correlate annotates the physical custody window. A GuC queue ID or VM
// ASID needs a lifetime-aware mapping to process custody before it can prove
// ownership. Even a sole candidate can be running beside a late fault.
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
	default:
		row.Scope = "diagnostic"
	}
	return row
}
