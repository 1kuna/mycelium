//go:build darwin || linux

package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestMachineAlertDestinations(t *testing.T) {
	db := filepath.Join(t.TempDir(), "queue.db")
	received := make(chan contract.HealthNotification, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var n contract.HealthNotification
		if err := json.NewDecoder(r.Body).Decode(&n); err != nil {
			t.Error(err)
		}
		received <- n
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	if err := SetAlerts(db, srv.URL); err != nil {
		t.Fatal(err)
	}
	if err := TestAlerts(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	n := <-received
	if n.Kind != "test" || n.Since.IsZero() || n.OutageID == "" || n.DeliveryID == "" || len(n.Machines) != 1 {
		t.Fatal(n)
	}
	script := filepath.Join(t.TempDir(), "receiver")
	t.Setenv(contract.EnvToken, "fixture")
	t.Setenv(contract.EnvJoin, "fixture")
	if err := os.WriteFile(script, []byte(`#!/bin/sh
[ -z "$MYCE_TOKEN$MYCE_JOIN" ] || exit 1
cat > "$0.json"
exit 78
`), 0700); err != nil {
		t.Fatal(err)
	}
	if reason, paused := (destination{Address: script}).send(t.Context(), n); !paused || reason != "exit status 78" {
		t.Fatal(reason, paused)
	}
	b, err := os.ReadFile(script + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var got contract.HealthNotification
	if json.Unmarshal(b, &got) != nil || !reflect.DeepEqual(got, n) {
		t.Fatalf("command received %s", b)
	}
}

func TestMachineAlertWindows(t *testing.T) {
	var s notices
	steady := map[string]time.Time{}
	v := contract.View{OpenedAt: t0.Add(-time.Hour), Machines: []contract.MachineView{
		{ID: "first.local", LastSeen: t0, Silent: true},
		{ID: "second", LastSeen: t0.Add(4 * time.Second), Silent: true},
		{ID: "new", Silent: true},
		{ID: "off", LastSeen: t0, Silent: true, Off: "maintenance"},
		{ID: "held", LastSeen: t0, Silent: true, Holds: contract.HostHolds{{Reason: "update"}}},
	}}
	check := func(at time.Duration, want int) {
		t.Helper()
		v.At = t0.Add(at)
		s.observe(v, steady)
		if len(s.Pending) != want {
			t.Fatalf("at %s: %+v", at, s.Pending)
		}
	}
	check(5*time.Minute, 0)
	check(5*time.Minute+5*time.Second, 1)
	if n := s.Pending[0]; len(n.Machines) != 2 || n.Machines[0].Name != "first" || n.Kind != "down" {
		t.Fatal(n)
	}
	for i := range 2 {
		v.Machines[i].LastSeen = time.Time{}
		v.Machines[i].Silent = false
	}
	v.OpenedAt = t0.Add(6 * time.Minute)
	check(6*time.Minute, 1)
	for i := range 2 {
		v.Machines[i].Fresh = true
	}
	check(7*time.Minute, 1)
	v.Machines[0].Fresh = false
	check(8*time.Minute, 1)
	v.Machines[0].Fresh = true
	check(9*time.Minute, 1)
	check(10*time.Minute, 1)
	check(11*time.Minute, 2)
	check(12*time.Minute, 2)
	if n := s.Pending[1]; n.Kind != "back" || n.OutageID != s.Pending[0].OutageID || n.DeliveryID == s.Pending[0].DeliveryID {
		t.Fatal(n)
	}
}
