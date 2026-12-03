package myce

import (
	"sort"
	"sync"
	"time"
)

type RejectedRequest struct {
	Route    string    `json:"route"`
	Code     string    `json:"code"`
	Field    string    `json:"field,omitempty"`
	Count    uint64    `json:"count"`
	LastSeen time.Time `json:"last_seen"`
}

type rejectedRequestKey struct{ route, code, field string }

type rejectedRequests struct {
	mu   sync.Mutex
	rows map[rejectedRequestKey]*RejectedRequest
}

func (r *rejectedRequests) record(route, code, field string, now time.Time) {
	if route == "" {
		route = "unmatched"
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.rows == nil {
		r.rows = make(map[rejectedRequestKey]*RejectedRequest)
	}
	k := rejectedRequestKey{route, code, field}
	v := r.rows[k]
	if v == nil {
		v = &RejectedRequest{Route: route, Code: code, Field: field}
		r.rows[k] = v
	}
	v.Count++
	v.LastSeen = now
}

func (r *rejectedRequests) snapshot() []RejectedRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]RejectedRequest, 0, len(r.rows))
	for _, v := range r.rows {
		out = append(out, *v)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Route != out[j].Route {
			return out[i].Route < out[j].Route
		}
		if out[i].Code != out[j].Code {
			return out[i].Code < out[j].Code
		}
		return out[i].Field < out[j].Field
	})
	return out
}

func (q *Queue) recordRejectedRequest(route, code, field string) {
	q.rejectedRequests.record(route, code, field, q.clock.Now())
	q.statusCache.mu.Lock()
	q.statusCache.data, q.statusCache.compact = "", ""
	q.statusCache.mu.Unlock()
}
