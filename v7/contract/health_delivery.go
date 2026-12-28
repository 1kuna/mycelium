package contract

import (
	"strconv"
	"time"
)

const HealthDeliveries = "api.health.deliveries"

type AlertFailure struct {
	Since  time.Time `json:"since"`
	Reason string    `json:"reason"`
	Paused bool      `json:"paused"`
}

type HealthNotification struct {
	DeliveryID string          `json:"delivery_id"`
	OutageID   string          `json:"outage_id"`
	Kind       string          `json:"kind"`
	Machines   []HealthMachine `json:"machines"`
	Title      string          `json:"title"`
	Text       string          `json:"text"`
	Since      time.Time       `json:"since"`
}

type HealthMachine struct {
	ID   string `json:"id"`
	Name string `json:"name,omitempty"`
}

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

func ReconcileHealth(records map[string]HealthDelivery, alerts []Alert, now time.Time) bool {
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
		if current[key] {
			continue
		}
		// Only expire pairs the receiver has never seen. An accepted
		// opening always owes a close, however long the outage.
		if !rec.Opened && !now.Before(rec.Alert.Since.Add(WebhookRetention)) {
			delete(records, key)
			changed = true
		} else if !rec.Closing {
			rec.Closing = true
			records[key] = rec
			changed = true
		}
	}
	return changed
}

func (r *HealthDelivery) RecordResult(now time.Time, success bool) (due time.Time, keep bool) {
	if !success {
		r.Failures = min(r.Failures+1, 7) // stop changing durable state at maximum backoff
		return now.Add(5 * time.Second << (r.Failures - 1)), true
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
