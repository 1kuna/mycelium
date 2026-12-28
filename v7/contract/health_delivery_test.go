package contract

import (
	"testing"
	"time"
)

func TestExpireHealthDropsUndeliveredClosedAlerts(t *testing.T) {
	now := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	old := now.Add(-WebhookRetention)
	records := map[string]HealthDelivery{
		"active/":  {Alert: Alert{Code: "active", Since: old}},
		"clearing": {Alert: Alert{Since: old}},
		"old":      {Closing: true, Alert: Alert{Since: old}},
		"open":     {Opened: true, Closing: true, Alert: Alert{Since: old}},
		"new":      {Closing: true, Alert: Alert{Since: now.Add(-time.Hour)}},
	}
	if !ReconcileHealth(records, []Alert{{Code: "active", Since: old}}, now) {
		t.Fatal("expired alert was not removed")
	}
	if _, ok := records["old"]; ok {
		t.Fatal("old undelivered pair was retained")
	}
	if len(records) != 3 || records["active/"].Closing || !records["open"].Opened || !records["new"].Closing {
		t.Fatalf("remaining alerts = %+v", records)
	}
}
