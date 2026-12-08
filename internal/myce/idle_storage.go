package myce

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"time"
)

// idleSpan is what a slot did: its state, the blocking reason's code, its
// activity and the rule a defect breaks.
type idleSpan struct {
	State, Reason, Activity, Defect string
}

// idleRow is one slot's seconds in one span within one hour, as stored.
type idleRow struct {
	Series  idleSeries
	Hour    int64 // Unix seconds of the hour's start.
	Span    idleSpan
	Seconds float64
}

// The report's window is the history's: hours older than it are dropped. The
// file is rewritten when an hour closes and at shutdown, so a crash loses at
// most the current hour, which the report shows as unknown.
func (q *Queue) openIdleHistory(path string) {
	h := &q.idleHistory
	h.path, h.hours = path, map[idleSeries]map[int64]map[idleSpan]float64{}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	var rows []idleRow
	if err == nil {
		err = json.Unmarshal(data, &rows)
	}
	if err != nil {
		log.Printf("host idle evidence unreadable; starting empty: %v", err)
		return
	}
	for _, r := range rows {
		h.add(r.Series, r.Hour, r.Span, r.Seconds)
	}
}

func (q *Queue) closeIdleHistory() error {
	h := &q.idleHistory
	h.captureMu.Lock()
	h.stopped = true
	done := h.done
	h.captureMu.Unlock()
	if done != nil {
		<-done
	}
	h.mu.Lock()
	h.dirty = h.path != ""
	h.mu.Unlock()
	return h.flush()
}

// flushIdleEvidence runs on the tick's goroutine, outside q.mu.
func (q *Queue) flushIdleEvidence() {
	if err := q.idleHistory.flush(); err != nil {
		log.Printf("host idle evidence write deferred: %v", err)
	}
}

func (h *idleHistory) flush() error {
	h.flushMu.Lock()
	defer h.flushMu.Unlock()
	h.mu.Lock()
	if !h.dirty {
		h.mu.Unlock()
		return nil
	}
	var rows []idleRow
	for series, hours := range h.hours {
		for hour, spans := range hours {
			for span, seconds := range spans {
				rows = append(rows, idleRow{series, hour, span, seconds})
			}
		}
	}
	h.dirty = false
	h.mu.Unlock()
	data, err := json.Marshal(rows)
	if err == nil {
		err = writeFileAtomic(h.path, data, 0o600, nil)
	}
	if err != nil {
		h.mu.Lock()
		h.dirty = true
		h.mu.Unlock()
	}
	return err
}

// add counts seconds of a span in an hour and drops hours past the window.
func (h *idleHistory) add(series idleSeries, hour int64, span idleSpan, seconds float64) {
	hours := h.hours[series]
	if hours == nil {
		hours = map[int64]map[idleSpan]float64{}
		h.hours[series] = hours
	}
	if hours[hour] == nil {
		hours[hour] = map[idleSpan]float64{}
		h.dirty = true // The previous hour closed.
		for old := range hours {
			if old <= hour-int64(idleReportWindow/time.Second) {
				delete(hours, old)
			}
		}
	}
	hours[hour][span] += seconds
}

func (q *Queue) readIdleStatus(ctx context.Context, now time.Time) (*IdleReport, error) {
	since := now.Add(-idleReportWindow)
	slots, err := q.slotReport(ctx, since, now)
	if err != nil {
		return nil, err
	}
	return &IdleReport{Since: since, Through: now, Slots: slots}, nil
}
