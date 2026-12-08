package myce

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"
)

const idleReportWindow = 168 * time.Hour

// slotReport is each slot's hours over the window: every stored hour that
// overlaps it, the time since the latest observation, and the rest unknown.
func (q *Queue) slotReport(ctx context.Context, since, through time.Time) (*UtilizationReport, error) {
	r := &UtilizationReport{Since: since, Through: through, Cards: []CardUtilization{},
		Coverage: "elapsed hours per accelerator or CPU pool, by the hour; unknown spans show the reason."}
	if !through.After(since) {
		return r, nil
	}
	h := &q.idleHistory
	h.captureMu.Lock()
	latest := h.latest
	h.captureMu.Unlock()
	h.mu.Lock()
	current, observed, revision := h.previous, h.at, h.revision
	stored := map[idleSeries]map[idleSpan]float64{}
	for series, hours := range h.hours {
		for hour, spans := range hours {
			if start := time.Unix(hour, 0); start.Add(time.Hour).After(since) && start.Before(through) {
				for span, seconds := range spans {
					if stored[series] == nil {
						stored[series] = map[idleSpan]float64{}
					}
					stored[series][span] += seconds
				}
			}
		}
	}
	h.mu.Unlock()
	live := revision >= latest && !observed.After(through)

	cards := map[idleSeries]*CardUtilization{}
	card := func(series idleSeries) error {
		if cards[series] != nil {
			return nil
		}
		var id IdleSlotIdentity
		if err := json.Unmarshal([]byte(series), &id); err != nil {
			return err
		}
		cards[series] = &CardUtilization{Host: id.Host, Machine: id.Machine, Device: id.Device, Platform: id.Platform,
			Current: cardUnknown, CurrentReason: idleMissingReport, Hours: map[string]float64{}}
		return nil
	}
	// A slot present in inventory gets the full window; retired slots are
	// reported from the hours they have.
	if index := q.readIndex(ctx); index != nil {
		state, err := index.capture.generation.live(ctx)
		if err != nil {
			return nil, err
		}
		for _, m := range state.Machines {
			if m.Replacement != nil {
				continue
			}
			targets := []*Machine{m}
			if m.Devices != nil {
				targets = []*Machine{cpuMachineView(m)}
				for _, d := range m.Devices {
					target := d.machine(*m)
					targets = append(targets, &target)
				}
			}
			for _, t := range targets {
				if err := card(slotIdleSeries(t)); err != nil {
					return nil, err
				}
			}
		}
	}
	for series := range stored {
		if err := card(series); err != nil {
			return nil, err
		}
	}
	for series, c := range cards {
		covered := 0.0
		for span, seconds := range stored[series] {
			r.addSlot(c, seconds/3600, span)
			covered += seconds
		}
		if e, ok := current[series]; ok && live {
			stop := through
			if !e.validUntil.IsZero() {
				stop = minTime(stop, e.validUntil)
			}
			if stop.Equal(through) {
				c.Current, c.CurrentReason, c.CurrentDefect = e.State, string(e.Reason), e.slot.Defect
			}
			from := maxTime(since, observed)
			if stop.After(from) {
				r.addSlot(c, stop.Sub(from).Hours(), idleSpan{e.State, string(e.Reason), e.slot.Activity, e.slot.Defect})
				covered += stop.Sub(from).Seconds()
			}
		}
		if rest := through.Sub(since).Seconds() - covered; rest > 0 {
			r.addSlot(c, rest/3600, idleSpan{State: cardUnknown, Reason: idleMissingReport})
		}
		r.IdleCardHoursWhileWait += c.Hours[cardIdleWorkWaiting]
		for code, hours := range c.DefectByReason {
			r.DefectCardHoursWhileWait += hours
			addSlotHours(&r.DefectHoursByCode, code, hours)
		}
		r.BusyCardHoursWhileWait += c.Hours[cardBusyWorkWaiting]
		r.UnknownCardHours += c.Hours[cardUnknown]
		r.Cards = append(r.Cards, *c)
	}
	if r.nonProductionHours > 0 {
		share := r.nonProductionBusyHours / r.nonProductionHours
		r.NonProductionBusyShare = &share
	}
	slices.SortFunc(r.Cards, func(a, b CardUtilization) int {
		return strings.Compare(a.Host+"/"+a.Machine+"/"+a.Device, b.Host+"/"+b.Machine+"/"+b.Device)
	})
	return r, nil
}

func (r *UtilizationReport) addSlot(c *CardUtilization, hours float64, s idleSpan) {
	c.Hours[s.State] += hours
	if c.Platform != "cpu" && (s.Activity == slotIdle || s.Activity == slotRunning) {
		r.nonProductionHours += hours
		if s.Activity == slotRunning {
			r.nonProductionBusyHours += hours
		}
	}
	switch s.State {
	case cardIdleWorkWaiting:
		addSlotHours(&c.IdleByReason, s.Reason, hours)
		if s.Defect != "" {
			addSlotHours(&c.DefectByReason, s.Reason, hours)
		}
	case cardBusyWorkWaiting:
		addSlotHours(&c.BusyByReason, s.Reason, hours)
	case cardHeld:
		addSlotHours(&c.HeldByReason, s.Reason, hours)
	case cardUnknown:
		addSlotHours(&c.UnknownByReason, s.Reason, hours)
	}
}

func addSlotHours(dst *map[string]float64, reason string, hours float64) {
	if reason == "" {
		return
	}
	if *dst == nil {
		*dst = map[string]float64{}
	}
	(*dst)[reason] += hours
}
