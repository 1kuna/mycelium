package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/xefault"
)

// Bound the check-in payload even on a card stuck in a fault loop.
const xeHistory = 32

// Avoid repeatedly compiling a kernel against a card whose check just failed.
const xeCheckRetry = time.Minute

type xeCard struct {
	contract.XPUHealth
	Resetting []string `json:"resetting,omitempty"` // tile/GT pairs awaiting a terminal reset event
	revision  uint64
	checking  bool
	retryAt   time.Time
}

type xeState struct {
	Boot   string             `json:"boot"`
	Cursor string             `json:"cursor"`
	Since  time.Time          `json:"since"`
	Cards  map[string]*xeCard `json:"cards"` // PCI address, even if inventory IDs change
}

func (w *worker) xePath() string { return filepath.Join(w.cfg.Node.StateRoot, "xe-faults.json") }

func (w *worker) loadXE() {
	if w.cfg.Xe == nil {
		return
	}
	boot, err := w.cfg.Xe.BootID()
	if err != nil {
		log.Printf("worker: Xe boot ID: %v", err)
		w.xeUnavailable = true
		return
	}
	if b, err := os.ReadFile(w.xePath()); err == nil {
		if err := json.Unmarshal(b, &w.xe); err != nil {
			log.Printf("worker: Xe fault state: %v", err)
			w.xe = xeState{}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		log.Printf("worker: Xe fault state: %v", err)
	}
	if w.xe.Boot != boot {
		w.xe.Boot, w.xe.Cursor, w.xe.Since = boot, "", w.clock.Now()
		for _, card := range w.xe.Cards {
			if card.BlocksStart() {
				card.State, card.Resetting = contract.XPUQualifying, nil
			}
		}
	}
	if w.xe.Cards == nil {
		w.xe.Cards = map[string]*xeCard{}
	}
	w.saveXELocked()
}

func (w *worker) saveXELocked() {
	data, err := json.Marshal(w.xe)
	if err == nil {
		err = writeAtomic(w.xePath(), data)
	}
	if err != nil {
		log.Printf("worker: save Xe faults: %v", err)
	}
}

func (w *worker) watchXE(ctx context.Context) {
	fallback := false
	for ctx.Err() == nil {
		w.mu.Lock()
		since, cursor := w.xe.Since, w.xe.Cursor
		w.mu.Unlock()
		if fallback {
			cursor = "" // journal rotation may have discarded the persisted cursor
		}
		err := w.cfg.Xe.Follow(ctx, since, cursor, func() { w.xeMonitor(true) }, w.observeXE)
		if ctx.Err() != nil {
			return
		}
		if w.xeMonitor(false) {
			log.Printf("worker: Xe journal stream ended: %v", err)
		}
		fallback = cursor != ""
		select {
		case <-ctx.Done():
			return
		case <-w.clock.After(w.currentPeriod()):
		}
	}
}

func (w *worker) xeMonitor(available bool) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.xeUnavailable == !available {
		return false
	}
	w.xeUnavailable = !available
	w.poke()
	return true
}

func (w *worker) observeXE(e xefault.Event) {
	// Serialise with the final start handshake. A reset cannot slip past a
	// launch whose readiness was checked just before a driver event.
	w.startMu.Lock()
	defer w.startMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	if e.At.Before(w.xe.Since) || e.Cursor != "" && e.Cursor == w.xe.Cursor {
		w.poke()
		return
	}
	w.xe.Cursor, w.xe.Since = e.Cursor, e.At
	for _, d := range w.inventory.Devices {
		if d.Platform == "xpu" && d.Identity == e.PCI {
			w.applyXELocked(e, d)
			break
		}
	}
	w.saveXELocked()
	w.poke()
}

func (w *worker) applyXELocked(e xefault.Event, d contract.Device) {
	card := w.xe.Cards[d.Identity]
	if card == nil {
		card = &xeCard{XPUHealth: contract.XPUHealth{PCI: d.Identity, State: contract.XPUReady}}
		w.xe.Cards[d.Identity] = card
	}
	windows := slices.Clone(w.xeRecent)
	for _, a := range w.attempts {
		if a.rec.Custody != nil || !a.xeStarted.IsZero() {
			started := a.rec.StartedAt
			if !a.xeStarted.IsZero() {
				started = a.xeStarted
			}
			end := a.xeEnded
			if a.rec.Result != nil && end.IsZero() {
				end = a.rec.StartedAt.Add(a.rec.Result.Run)
			}
			windows = append(windows, xefault.Attempt{Ref: a.ref, Devices: a.launch.Devices, Started: started, End: end})
		}
	}
	row := xefault.Correlate(e, d.ID, windows)
	card.Events = append(card.Events, row)
	if len(card.Events) > xeHistory {
		card.Events = slices.Clone(card.Events[len(card.Events)-xeHistory:])
	}

	card.revision++ // a check coincident with any kernel fault cannot qualify the card
	cardFault := row.Scope == "card"
	if cardFault && card.State != contract.XPUWedged {
		card.CheckedAt, card.retryAt = nil, time.Time{}
		switch e.Kind {
		case contract.XPUWedge:
			card.State, card.Resetting = contract.XPUWedged, nil
		case contract.XPUGTStart:
			card.State = contract.XPUResetting
			if !slices.Contains(card.Resetting, e.GT) {
				card.Resetting = append(card.Resetting, e.GT)
			}
		default:
			card.Resetting = slices.DeleteFunc(card.Resetting, func(gt string) bool { return gt == e.GT })
			if len(card.Resetting) == 0 {
				card.State = contract.XPUQualifying
			}
		}
	}
	for _, a := range w.attempts {
		if !slices.Contains(a.launch.Devices, d.ID) {
			continue
		}
		atEvent := slices.Contains(row.Attempts, a.ref)
		notStarted := a.rec.Custody == nil && a.xeStarted.IsZero()
		if cardFault && (atEvent || notStarted) || row.Scope == "attempt" && atEvent && a.stop == nil {
			// Card faults also withdraw launches still staging or checking
			// the environment. They are barred locally even if just granted.
			w.haltLocked(a, stopReq{cause: contract.StopDeviceFault, xe: e.Kind})
		}
	}
}

func (w *worker) xeBlocked(device contract.Device) bool {
	card := w.xe.Cards[device.Identity]
	return device.Platform == "xpu" && card != nil && card.BlocksStart()
}

// Copy the bounded journal for the check-in without sharing mutable slices.
func (w *worker) xeHealthLocked() []contract.XPUHealth {
	var out []contract.XPUHealth
	for _, d := range w.inventory.Devices {
		if d.Platform != "xpu" || w.xe.Boot == "" {
			continue
		}
		h := contract.XPUHealth{Device: d.ID, PCI: d.Identity, State: contract.XPUReady}
		if card := w.xe.Cards[d.Identity]; card != nil {
			h = card.XPUHealth
			h.Device, h.Events = d.ID, slices.Clone(h.Events)
		}
		out = append(out, h)
	}
	return out
}

func (w *worker) checkXE(ctx context.Context, off map[string]string, hostOff bool) {
	if hostOff || ctx.Err() != nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, d := range w.inventory.Devices {
		card := w.xe.Cards[d.Identity]
		if d.Platform != "xpu" || card == nil || card.checking || off[d.ID] != "" ||
			card.State != contract.XPUQualifying && card.State != contract.XPUCheckFailed ||
			w.clock.Now().Before(card.retryAt) {
			continue
		}
		busy := false
		for _, a := range w.attempts {
			if slices.Contains(a.launch.Devices, d.ID) && a.phase != contract.PhaseExited &&
				a.phase != contract.PhaseReleased && a.phase != contract.PhaseRefused {
				busy = true
				break
			}
		}
		if !busy {
			card.checking = true
			go w.qualifyXE(ctx, d.Identity, card.revision)
		}
	}
}

func (w *worker) qualifyXE(ctx context.Context, pci string, revision uint64) {
	err := w.cfg.Xe.Check(ctx, pci)
	w.mu.Lock()
	defer w.mu.Unlock()
	card := w.xe.Cards[pci]
	card.checking = false
	if ctx.Err() == nil && (card.State == contract.XPUQualifying || card.State == contract.XPUCheckFailed) {
		now := w.clock.Now()
		if err == nil && card.revision == revision {
			card.State, card.CheckedAt = contract.XPUReady, &now
			w.readInv = true // recover a PCI card whose memory query failed during the reset
			select {
			case w.sampleWake <- struct{}{}:
			default:
			}
		} else {
			card.State, card.retryAt = contract.XPUCheckFailed, now.Add(xeCheckRetry)
			if err != nil {
				log.Printf("worker: Xe compute check %s: %v", pci, err)
			} else {
				log.Printf("worker: Xe fault on %s during the compute check", pci)
			}
		}
		w.saveXELocked()
	}
	w.poke()
}

func (w *worker) recordXEStop(a *attempt, code string) {
	if a.rec.XeStop == code {
		return
	}
	a.rec.XeStop = code
	if err := writeRecord(w.cfg.Node.StateRoot, a.rec); err != nil {
		log.Printf("worker: %v: record Xe stop: %v", a.ref, err)
	}
}

func (w *worker) restoreXEStop(a *attempt) {
	if a.rec.XeStop != "" && a.rec.Result == nil {
		w.haltLocked(a, stopReq{cause: contract.StopDeviceFault, xe: a.rec.XeStop})
	}
}

func (w *worker) rememberXE(a *attempt) {
	if a == nil || !a.xpu || a.xeEnded.IsZero() {
		return
	}
	start := a.xeStarted
	if start.IsZero() {
		start = a.rec.StartedAt
	}
	w.xeRecent = append(w.xeRecent, xefault.Attempt{Ref: a.ref, Devices: a.launch.Devices, Started: start, End: a.xeEnded})
	if len(w.xeRecent) > xeHistory {
		w.xeRecent = w.xeRecent[1:]
	}
}
