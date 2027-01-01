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
		{ID: "held", LastSeen: t0, Silent: true, Holds: contract.HostHolds{{Reason: "trial", Only: []string{"*/test"}}, {Reason: "update"}}},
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
	down := s.Pending[0]
	s.Pending = nil // acknowledged
	for i := range 2 {
		v.Machines[i].LastSeen = time.Time{}
		v.Machines[i].Silent = false
	}
	v.OpenedAt = t0.Add(6 * time.Minute)
	check(6*time.Minute, 0)
	for i := range 2 {
		v.Machines[i].Fresh = true
	}
	check(7*time.Minute, 0)
	v.Machines[0].Fresh = false
	check(8*time.Minute, 0)
	v.Machines[0].Fresh = true
	check(9*time.Minute, 0)
	check(10*time.Minute, 0)
	check(11*time.Minute, 1)
	check(12*time.Minute, 1)
	if n := s.Pending[0]; n.Kind != "back" || n.OutageID != down.OutageID || n.DeliveryID == down.DeliveryID {
		t.Fatal(n)
	}
}

func TestMachineAlertDuringPartialHold(t *testing.T) {
	var s notices
	s.observe(contract.View{At: t0.Add(6 * time.Minute), OpenedAt: t0.Add(-time.Hour), Machines: []contract.MachineView{
		{ID: "partial", LastSeen: t0, Silent: true, Holds: contract.HostHolds{{Reason: "trial", Only: []string{"*/test"}, BlockProduction: true}}},
	}}, map[string]time.Time{})
	if len(s.Pending) != 1 || s.Pending[0].Kind != "down" {
		t.Fatalf("a machine that still takes some work went down unreported: %+v", s.Pending)
	}
}

func TestMachineAlertLongRestart(t *testing.T) {
	var s notices
	steady := map[string]time.Time{}
	v := contract.View{At: t0, OpenedAt: t0, Machines: []contract.MachineView{{ID: "quick", LastSeen: t0}, {ID: "slow", LastSeen: t0}, {ID: "lost", LastSeen: t0}}}
	s.observe(v, steady)
	v.OpenedAt = t0.Add(15 * time.Minute)
	for i := range v.Machines {
		v.Machines[i].Silent = true
	}
	v.Machines[2].LastSeen = time.Time{}
	for second := 0; second <= 300; second += 5 {
		v.At = v.OpenedAt.Add(time.Duration(second) * time.Second)
		for i, after := range []int{5, 60} {
			if second >= after {
				v.Machines[i].Silent = false
				v.Machines[i].LastSeen = v.At
				v.Machines[i].Fresh = true
			}
		}
		s.observe(v, steady)
		if second < 300 && len(s.Pending) > 0 {
			t.Fatal(s.Pending)
		}
	}
	if len(s.Pending) != 1 || len(s.Pending[0].Machines) != 1 || s.Pending[0].Machines[0].ID != "lost" {
		t.Fatal(s.Pending)
	}
}

func TestMachineAlertNoStalePairs(t *testing.T) {
	var s notices
	steady := map[string]time.Time{}
	for day := range 10 {
		last := t0.Add(time.Duration(day) * 24 * time.Hour)
		v := contract.View{At: last.Add(downWait), Machines: []contract.MachineView{{ID: "worker", Silent: true, LastSeen: last}}}
		s.observe(v, steady)
		if len(s.Pending) != 1 {
			t.Fatal(s.Pending)
		}
		v.Machines[0].Silent = false
		v.Machines[0].Fresh = true
		s.observe(v, steady)
		v.At = v.At.Add(backWait)
		s.observe(v, steady)
		if len(s.Pending) != 0 || len(s.Open) != 0 {
			t.Fatal(s)
		}
	}
}

func TestMachineAlertOnlyReportsActualReturns(t *testing.T) {
	for _, change := range []string{"off", "held", "forgotten", "all off"} {
		t.Run(change, func(t *testing.T) {
			var s notices
			steady := map[string]time.Time{}
			v := contract.View{At: t0.Add(downWait), Machines: []contract.MachineView{
				{ID: "a", Silent: true, LastSeen: t0}, {ID: "b", Silent: true, LastSeen: t0},
			}}
			s.observe(v, steady)
			down := s.Pending[0]
			s.Pending = nil // acknowledged
			switch change {
			case "off":
				v.Machines[1].Off = "update"
			case "held":
				v.Machines[1].Holds = contract.HostHolds{{Reason: "update"}}
			case "forgotten":
				v.Machines = v.Machines[:1]
			case "all off":
				for i := range v.Machines {
					v.Machines[i].Off = "update"
				}
			}
			s.observe(v, steady)
			if change == "all off" {
				if len(s.Pending) != 0 || len(s.Open) != 0 {
					t.Fatal(s)
				}
				return
			}
			// Restart with no fresh check-ins. Only the first worker returns.
			raw, err := json.Marshal(s)
			if err != nil {
				t.Fatal(err)
			}
			s = notices{}
			if err := json.Unmarshal(raw, &s); err != nil {
				t.Fatal(err)
			}
			steady = map[string]time.Time{}
			v.OpenedAt = v.At
			for i := range v.Machines {
				v.Machines[i].LastSeen = time.Time{}
			}
			s.observe(v, steady)
			v.Machines[0] = contract.MachineView{ID: "a", Fresh: true, LastSeen: v.At}
			s.observe(v, steady)
			v.At = v.At.Add(backWait)
			s.observe(v, steady)
			if len(s.Open) != 0 || len(s.Pending) != 1 {
				t.Fatal(s)
			}
			back := s.Pending[0]
			if back.Kind != "back" || back.OutageID != down.OutageID || !reflect.DeepEqual(back.Machines, down.Machines[:1]) || back.Title != "a is back" {
				t.Fatal(back)
			}
			if change == "off" {
				v.Machines[1].Off = ""
				v.At = v.At.Add(downWait)
				s.observe(v, steady)
				if len(s.Pending) != 1 {
					t.Fatal("still silent after maintenance", s.Pending)
				}
			}
		})
	}
}
