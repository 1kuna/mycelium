package contract

import (
	"strconv"
	"time"
)

const HealthDeliveries = "api.health.deliveries"

// HealthDelivery retains the original alert and external delivery ID
// throughout retries, including a close withdrawn by a reopen.
type HealthDelivery struct {
	ID       string `json:"delivery_id"`
	Alert    Alert  `json:"alert"`
	Opened   bool   `json:"opened,omitempty"`
	Closing  bool   `json:"closing,omitempty"`
	Failures int    `json:"failures,omitempty"`
}

func (r HealthDelivery) Ready(now, due time.Time) bool {
	return (!r.Opened || r.Closing) && !now.Before(due)
}

func ReconcileHealth(records map[string]HealthDelivery, alerts []Alert) bool {
	changed := false
	current := map[string]bool{}
	for _, a := range alerts {
		key := a.Code + "/" + a.Machine
		current[key] = true
		rec, ok := records[key]
		if !ok {
			rec = HealthDelivery{ID: "health/" + key + "/" + strconv.FormatInt(a.Since.Unix(), 10), Alert: a}
			changed = true
		}
		if rec.Closing {
			rec.Closing = false
			changed = true
		}
		records[key] = rec
	}
	for key, rec := range records {
		if current[key] || rec.Closing {
			continue
		}
		// A short-lived alert still owes its opening before its close.
		rec.Closing = true
		records[key] = rec
		changed = true
	}
	return changed
}

func (r *HealthDelivery) RecordResult(now time.Time, success bool) (due time.Time, keep bool) {
	if !success {
		r.Failures++
		return now.Add(5 * time.Second << min(r.Failures-1, 6)), true
	}
	if r.Closing && r.Opened {
		return time.Time{}, false
	}
	r.Opened, r.Failures = true, 0
	if r.Closing {
		return now, true
	}
	return time.Time{}, true
}
