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
	Resetting   []string          `json:"resetting,omitempty"`    // GTs awaiting a terminal reset event
	ResetStarts map[string]uint64 `json:"reset_starts,omitempty"` // most recent start per GT in this boot
	revision    uint64
	checking    bool
	retryAt     time.Time
}

type xeState struct {
	Boot  string             `json:"boot"`
	Cards map[string]*xeCard `json:"cards"` // PCI address, even if inventory IDs change
}

func (w *worker) xePath() string { return filepath.Join(w.cfg.Node.StateRoot, "xe-faults.json") }

func (w *worker) loadXE() {
	if w.cfg.Xe == nil {
		return
	}
	w.xeUnavailable = true
	w.xe = xeState{}
	if b, err := os.ReadFile(w.xePath()); err == nil {
		if err := json.Unmarshal(b, &w.xe); err != nil {
			log.Printf("worker: Xe fault state: %v", err)
			w.xe = xeState{}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		log.Printf("worker: Xe fault state: %v", err)
	}
	if w.xe.Cards == nil {
		w.xe.Cards = map[string]*xeCard{}
	}
	boot, err := w.cfg.Xe.BootID()
	if err != nil {
		log.Printf("worker: Xe boot ID: %v", err)
	}
	w.xeBootLocked(boot)
	// A ready file may predate a failed quarantine write. A new worker
	// needs fresh journal coverage and a compute pass even with that file.
	w.holdXELocked(false)
}

func (w *worker) xeBootLocked(boot string) {
	if boot == "" || boot == w.xe.Boot {
		return
	}
	w.xe.Boot = boot
	for _, card := range w.xe.Cards {
		if card != nil {
			card.State, card.Resetting, card.ResetStarts = contract.XPUQualifying, nil, nil
		}
	}
}

func (w *worker) xeCardLocked(pci string) *xeCard {
	card := w.xe.Cards[pci]
	if card == nil {
		card = &xeCard{XPUHealth: contract.XPUHealth{PCI: pci, State: contract.XPUQualifying}}
		w.xe.Cards[pci] = card
	}
	return card
}

func (w *worker) holdXELocked(coverageLost bool) {
	for _, d := range w.inventory.Devices {
		if d.Platform != "xpu" {
			continue
		}
		w.xeCardLocked(d.Identity)
	}
	for _, card := range w.xe.Cards {
		if card == nil {
			continue
		}
		card.revision++
		card.CheckedAt = nil
		if card.State != contract.XPUWedged && (coverageLost || card.State != contract.XPUResetting) {
			card.State, card.Resetting = contract.XPUQualifying, nil
		}
	}
}

func (w *worker) saveXELocked() bool {
	data, err := json.Marshal(w.xe)
	if err == nil {
		err = writeAtomic(w.xePath(), data)
	}
	if err != nil {
		log.Printf("worker: save Xe faults: %v", err)
		w.holdXELocked(false)
		return false
	}
	return true
}

func (w *worker) watchXE(ctx context.Context) {
	w.mu.Lock()
	loaded := w.xe.Cards != nil
	w.mu.Unlock()
	if !loaded {
		// A worker with no Xe devices need not read the journal. Start the
		// monitor if a later inventory refresh discovers one.
		select {
		case <-ctx.Done():
			return
		case <-w.xeWake:
		}
		w.mu.Lock()
		w.loadXE()
		w.mu.Unlock()
	}
	for ctx.Err() == nil {
		boot, err := w.cfg.Xe.BootID()
		if err == nil && boot == "" {
			err = errors.New("missing boot ID")
		}
		if err == nil {
			w.mu.Lock()
			w.xeBootLocked(boot)
			w.mu.Unlock()
			err = w.cfg.Xe.Follow(ctx, boot, func() { w.xeMonitor(true) }, w.observeXE)
		}
		if ctx.Err() != nil {
			return
		}
		w.xeMonitor(false)
		log.Printf("worker: Xe journal unavailable: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-w.clock.After(w.currentPeriod()):
		}
	}
}

func (w *worker) xeMonitor(available bool) {
	w.startMu.Lock()
	defer w.startMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.xeMonitorLocked(available)
}

func (w *worker) xeMonitorLocked(available bool) {
	unavailable := !available
	changed := w.xeUnavailable != unavailable
	if !unavailable && !changed {
		return
	}
	w.xeUnavailable = unavailable
	if unavailable {
		w.holdXELocked(true)
	}
	if changed {
		w.saveXELocked()
	}
	w.poke()
}

func (w *worker) observeXE(e xefault.Event) {
	// Apply the event and its hold together with respect to the final
	// device check and process-start handshake.
	w.startMu.Lock()
	defer w.startMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	if e.Kind == xefault.KernelLoss {
		if !w.xeUnavailable {
			log.Print("worker: kernel journal lost messages; holding Xe cards")
		}
		w.xeMonitorLocked(false)
		return
	}
	// Xe PCI events also matter while the card is missing from inventory.
	// Keep the hold by PCI and annotate attempts only with a known device ID.
	device := contract.Device{Identity: e.PCI}
	for _, d := range w.inventory.Devices {
		if d.Platform == "xpu" && d.Identity == e.PCI {
			device = d
			break
		}
	}
	w.applyXELocked(e, device)
	if !w.xeUnavailable {
		w.saveXELocked()
	}
	w.poke()
}

func (w *worker) applyXELocked(e xefault.Event, d contract.Device) {
	card := w.xeCardLocked(d.Identity)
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
	if !slices.ContainsFunc(card.Events, func(old contract.XPUEvent) bool {
		return old.At.Equal(row.At) && old.Kind == row.Kind
	}) {
		card.Events = append(card.Events, row)
		if len(card.Events) > xeHistory {
			card.Events = slices.Clone(card.Events[len(card.Events)-xeHistory:])
		}
	}

	card.revision++ // a check coincident with any kernel fault cannot qualify the card
	cardFault := row.Scope == "card"
	if cardFault && card.State != contract.XPUWedged {
		switch e.Kind {
		case contract.XPUWedge, contract.XPUGTFailed:
			// The driver declares the device wedged on a failed GT reset.
			card.State, card.Resetting = contract.XPUWedged, nil
		case contract.XPUGTStart:
			if tick, seen := card.ResetStarts[e.GT]; seen && e.Tick <= tick {
				break // replay of a reset already observed before this gap
			}
			if card.ResetStarts == nil {
				card.ResetStarts = map[string]uint64{}
			}
			card.ResetStarts[e.GT] = e.Tick
			card.State = contract.XPUResetting
			if !slices.Contains(card.Resetting, e.GT) {
				card.Resetting = append(card.Resetting, e.GT)
			}
		case contract.XPUGTDone:
			if e.Tick < card.ResetStarts[e.GT] {
				return // an older reset's completion cannot clear the current hold
			}
			card.Resetting = slices.DeleteFunc(card.Resetting, func(gt string) bool { return gt == e.GT })
			if len(card.Resetting) == 0 {
				card.State = contract.XPUQualifying
			}
		}
		card.CheckedAt, card.retryAt = nil, time.Time{}
	}
	if cardFault {
		for _, ref := range row.Attempts {
			if a := w.attempts[ref]; a != nil {
				w.haltLocked(a, stopReq{cause: contract.StopDeviceFault, xe: e.Kind})
			}
		}
	}
}

func (w *worker) xeBlocked(device contract.Device) bool {
	if device.Platform != "xpu" || w.cfg.Xe == nil {
		return false
	}
	card := w.xe.Cards[device.Identity]
	return w.xeUnavailable || card == nil || card.BlocksStart()
}

// Copy the bounded journal for the check-in without sharing mutable slices.
func (w *worker) xeHealthLocked() []contract.XPUHealth {
	var out []contract.XPUHealth
	for _, d := range w.inventory.Devices {
		if d.Platform != "xpu" || w.cfg.Xe == nil {
			continue
		}
		h := contract.XPUHealth{Device: d.ID, PCI: d.Identity, State: contract.XPUQualifying}
		if card := w.xe.Cards[d.Identity]; card != nil {
			h = card.XPUHealth
			h.Device, h.Events = d.ID, slices.Clone(h.Events)
		}
		if w.xeUnavailable && !h.BlocksStart() {
			h.State, h.CheckedAt = contract.XPUQualifying, nil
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
	if w.cfg.Xe == nil || w.xeUnavailable || w.xe.Cards == nil {
		return
	}
	for _, d := range w.inventory.Devices {
		if d.Platform != "xpu" || d.Identity == "" || off[d.ID] != "" {
			continue
		}
		card := w.xeCardLocked(d.Identity)
		if card.checking ||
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
			w.xeChecks.Add(1)
			go w.qualifyXE(ctx, d.Identity, card.revision)
		}
	}
}

func (w *worker) qualifyXE(ctx context.Context, pci string, revision uint64) {
	defer w.xeChecks.Done()
	err := w.cfg.Xe.Check(ctx, pci)
	w.mu.Lock()
	defer w.mu.Unlock()
	card := w.xe.Cards[pci]
	card.checking = false
	if ctx.Err() == nil && !w.xeUnavailable && (card.State == contract.XPUQualifying || card.State == contract.XPUCheckFailed) {
		now := w.clock.Now()
		if err == nil && card.revision == revision {
			card.State, card.CheckedAt = contract.XPUReady, &now
			if w.saveXELocked() {
				w.readInv = true // refresh a card whose memory query failed during reset
				select {
				case w.sampleWake <- struct{}{}:
				default:
				}
			} else {
				card.retryAt = now.Add(xeCheckRetry)
			}
		} else {
			card.State, card.retryAt = contract.XPUCheckFailed, now.Add(xeCheckRetry)
			if err != nil {
				log.Printf("worker: Xe compute check %s: %v", pci, err)
			} else {
				log.Printf("worker: Xe state changed on %s during the compute check", pci)
			}
			w.saveXELocked()
		}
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
