package myce

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"
)

const idleReportWindow = 168 * time.Hour

func (q *Queue) efficiencyStatus(ctx context.Context, report *EfficiencyReport, now time.Time) (*EfficiencyReport, error) {
	if report == nil {
		return nil, nil
	}
	utilization, err := q.slotReport(ctx, now.Add(-idleReportWindow), now, false)
	if err != nil {
		return nil, err
	}
	out := *report
	out.Utilization = utilization
	metrics := out.efficiencyMetrics()
	out.Metrics = &metrics
	return &out, nil
}

func (q *Queue) slotReport(ctx context.Context, since, through time.Time, intervals bool) (*UtilizationReport, error) {
	r := &UtilizationReport{Since: since, Through: through, Cards: []CardUtilization{},
		Coverage: "elapsed hours per accelerator or CPU pool; unknown spans show the reason. Measured fit is a counterfactual."}
	if !through.After(since) {
		return r, nil
	}
	h := &q.idleHistory
	h.captureMu.Lock()
	latest := h.latest
	h.captureMu.Unlock()
	h.mu.Lock()
	current, observed, revision := h.previous, h.at, h.revision
	h.mu.Unlock()

	cards := map[string]*CardUtilization{}
	cursors := map[string]time.Time{}
	card := func(key string) (*CardUtilization, error) {
		if c := cards[key]; c != nil {
			return c, nil
		}
		var id IdleSlotIdentity
		if err := json.Unmarshal([]byte(key), &id); err != nil {
			return nil, err
		}
		c := &CardUtilization{Host: id.Host, Machine: id.Machine, Device: id.Device, Platform: id.Platform,
			Current: cardUnknown, CurrentReason: idleMissingReport, Hours: map[string]float64{}}
		cards[key] = c
		return c, nil
	}

	// A slot present in inventory gets a full-window denominator, including
	// time before the first retained observation. Retired slots can still be
	// reported from overlapping history.
	if index := q.readIndex(ctx); index != nil {
		state, err := index.capture.generation.controlState()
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
				series := slotIdleSeries(t)
				c, err := card(series.key)
				if err != nil {
					return nil, err
				}
				if e, ok := current[series]; ok && revision >= latest && !observed.After(through) {
					switch {
					case e.validUntil.IsZero() || e.validUntil.After(through):
						c.Current, c.CurrentReason = e.State, string(e.Reason)
					case !e.inventoryUntil.IsZero() && !e.inventoryUntil.After(through):
						c.CurrentReason = idleStaleInventory
					}
				}
			}
		}
	}

	if h.db != nil {
		rows, err := h.db.QueryContext(ctx, `SELECT host,start,end,state,reason,data FROM host_idle_intervals
WHERE host>=x'66' AND host<x'74' AND end>? AND start<? ORDER BY host,start`, since.UnixNano(), through.UnixNano())
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		fits := map[string]WouldFitRow{}
		for rows.Next() {
			var series, state, reason string
			var start, end int64
			var data []byte
			if err := rows.Scan(&series, &start, &end, &state, &reason, &data); err != nil {
				return nil, err
			}
			kind, key := series[:1], series[1:]
			from, until := time.Unix(0, start).UTC(), time.Unix(0, end).UTC()
			if kind == fitSeries {
				fit := fits[state]
				fit.Blocker = state
				if !from.Before(since) {
					fit.Episodes++
				}
				fit.JobHours += minTime(through, until).Sub(maxTime(since, from)).Hours()
				fits[state] = fit
				continue
			}
			if kind != slotSeries {
				continue
			}
			c, err := card(key)
			if err != nil {
				return nil, err
			}
			cursor := maxTime(since, cursors[key])
			from, until = maxTime(cursor, from), minTime(through, until)
			if !until.After(from) {
				continue
			}
			if err := r.addSlot(ctx, c, cursor, from, cardUnknown, idleMissingReport, SlotRefusal{}, intervals); err != nil {
				return nil, err
			}
			var detail SlotRefusal
			if err := json.Unmarshal(data, &detail); err != nil {
				return nil, err
			}
			if err := r.addSlot(ctx, c, from, until, state, reason, detail, intervals); err != nil {
				return nil, err
			}
			cursors[key] = until
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		for _, name := range slices.Sorted(maps.Keys(fits)) {
			r.WouldFit = append(r.WouldFit, fits[name])
		}
	}
	for _, key := range slices.Sorted(maps.Keys(cards)) {
		c := cards[key]
		from, reason := maxTime(since, cursors[key]), idleMissingReport
		if e, ok := current[idleSeries{slotSeries, key}]; ok && revision >= latest && !observed.After(through) {
			cut := time.Time{}
			switch {
			case e.State == cardUnknown:
				cut, reason = observed, string(e.Reason)
			case !e.inventoryUntil.IsZero() && e.inventoryUntil.Before(through):
				cut, reason = e.inventoryUntil, idleStaleInventory
			}
			if err := r.addSlot(ctx, c, from, cut, cardUnknown, idleMissingReport, SlotRefusal{}, intervals); err != nil {
				return nil, err
			}
			from = maxTime(from, cut)
		}
		if err := r.addSlot(ctx, c, from, through, cardUnknown, reason, SlotRefusal{}, intervals); err != nil {
			return nil, err
		}
		r.IdleCardHoursWhileWait += c.Hours[cardIdleWorkWaiting]
		r.BusyCardHoursWhileWait += c.Hours[cardBusyWorkWaiting]
		r.UnknownCardHours += c.Hours[cardUnknown]
		r.Cards = append(r.Cards, *c)
	}
	slices.SortFunc(r.Cards, func(a, b CardUtilization) int {
		return strings.Compare(a.Host+"/"+a.Machine+"/"+a.Device, b.Host+"/"+b.Machine+"/"+b.Device)
	})
	slices.SortFunc(r.Intervals, func(a, b SlotIdleInterval) int {
		if order := strings.Compare(a.Host+"/"+a.Machine+"/"+a.Device, b.Host+"/"+b.Machine+"/"+b.Device); order != 0 {
			return order
		}
		return a.Start.Compare(b.Start)
	})
	return r, nil
}

func (r *UtilizationReport) addSlot(ctx context.Context, c *CardUtilization, from, until time.Time, state, reason string, detail SlotRefusal, intervals bool) error {
	if !until.After(from) {
		return nil
	}
	hours := until.Sub(from).Hours()
	c.Hours[state] += hours
	if c.Platform != "cpu" && (detail.Activity == slotIdle || detail.Activity == slotRunning) {
		r.nonProductionHours += hours
		if detail.Activity == slotRunning {
			r.nonProductionBusyHours += hours
		}
	}
	switch state {
	case cardIdleWorkWaiting:
		addSlotHours(&c.IdleByReason, reason, hours)
		addSlotHours(&c.IdleWouldFit, detail.WouldFit, hours)
	case cardBusyWorkWaiting:
		addSlotHours(&c.BusyByReason, reason, hours)
		addSlotHours(&c.BusyWouldFit, detail.WouldFit, hours)
	case cardHeld:
		addSlotHours(&c.HeldByReason, reason, hours)
	case cardUnknown:
		addSlotHours(&c.UnknownByReason, reason, hours)
	}
	if intervals {
		row := SlotIdleInterval{IdleSlotIdentity: IdleSlotIdentity{c.Host, c.Machine, c.Device, c.Platform}, Start: from, End: until,
			State: state, Reason: reason, SlotRefusal: detail}
		if err := chargeProjectionValue(ctx, row); err != nil {
			return err
		}
		r.Intervals = append(r.Intervals, row)
	}
	return nil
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
