package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func BenchmarkStatusHTTP(b *testing.B) {
	for _, tc := range []struct {
		name           string
		history, slots int
		query          string
	}{
		{"small", 70, 4, ""},
		{"history", 10000, 0, ""},
		{"large_idle", 10000, 64, ""},
		{"large_idle_no_gzip", 10000, 64, ""},
		{"history_page", 10000, 0, "?jobs=all&limit=50"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			v := contract.View{At: t0, Plan: contract.Plan{At: t0}}
			for i := 0; i < tc.slots; i++ {
				machine := fmt.Sprintf("worker-%02d", i/4)
				waiting := fmt.Sprintf("waiting-%d", i)
				v.Plan.Idle = append(v.Plan.Idle, contract.IdleSlot{Machine: machine, Slot: fmt.Sprintf("cuda:%d", i%4), Job: waiting})
				v.Jobs = append(v.Jobs, contract.Job{ID: waiting, State: contract.StateQueued, Queued: t0.Add(-time.Hour)})
			}
			for i := 0; i < tc.history; i++ {
				finished := t0.Add(-time.Duration(i+1) * time.Minute)
				v.Jobs = append(v.Jobs, contract.Job{
					ID: fmt.Sprintf("done-%05d", i), Machine: fmt.Sprintf("worker-%02d", i/4%16),
					State: contract.StateFailed, Queued: finished.Add(-time.Minute), FinishedAt: &finished,
					AllocatedDevices: []string{fmt.Sprintf("cuda:%d", i%4)}, Spec: contract.Spec{Project: "example", Name: "process batch"},
				})
			}
			q := &fakeQueue{}
			q.view = v
			s := &server{q: q}
			r := httptest.NewRequest(http.MethodGet, "/api/status"+tc.query, nil)
			if tc.name != "large_idle_no_gzip" {
				r.Header.Set("Accept-Encoding", "gzip")
			}
			b.ReportAllocs()
			for b.Loop() {
				w := httptest.NewRecorder()
				s.status(w, r)
				if w.Code != http.StatusOK {
					b.Fatalf("status %d: %s", w.Code, w.Body)
				}
			}
		})
	}
}
