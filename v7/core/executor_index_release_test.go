//go:build demand_release && !race

package core

import (
	"bytes"
	"fmt"
	"io"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
)

// Isolate the local executor's contribution to the P1 check-in budget.
// The separate transport qualification includes peer preparation and Raft.
func TestIndexedCheckinLoad(t *testing.T) {
	e := newEnv(t)
	e.q.Close()
	seed(t, e.cfg.DB, 0, 500)
	e.open()
	for i := range 10 {
		e.checkin(fmt.Sprintf("m%02d", i), "s")
	}
	r, j, _ := migrateCommands(t, e)
	must(t, j.Close())
	must(t, r.data.PrepareIndex(t.Context()))
	var elapsed []time.Duration
	held := map[string][]contract.AttemptReport{}
	staged := map[string][]contract.LaunchVersion{}
	starts := map[contract.AttemptRef]string{}
	reporting := map[string]bool{}
	for i := range 1000 {
		choices := func() command.Facts {
			f := workerChoices(r, 2)
			f.Clock = t0.Add(time.Duration(i/10) * time.Second).UnixNano()
			f.Arrival = f.Clock
			return f
		}
		report := workerRound(uint64(i/10 + 1))
		report.Machine = fmt.Sprintf("m%02d", i%10)
		report.Session = "s"
		report.Sample.Sequence = report.Round
		report.Attempts = held[report.Machine]
		report.ControlBytes = contract.ControlBytes
		report.Staged = staged[report.Machine]
		report.SupportsSharedHost = true
		f := choices()
		report.Sample.At = time.Unix(0, f.Arrival).UTC()
		began := time.Now()
		in, raw := captureAdmin(t, command.Request{Op: command.Checkin}, report)
		x, prior, err := r.begin(t.Context(), in, bytes.NewReader(raw), f, false)
		must(t, err)
		if prior != nil {
			t.Fatal("duplicate admission")
		}
		got, err := x.finishPrivate(t.Context())
		must(t, err)
		must(t, r.data.Confirm(t.Context(), x.binding, x.seal))
		must(t, x.publish(t.Context(), in, got))
		var reply contract.CheckinReply
		root := r.data.Current()
		must(t, r.data.Read(t.Context(), func(v *paged.View) error {
			var err error
			reply, err = x.receipt.checkinReply(v, contract.CheckinBinding{Cluster: "test", Term: f.Term}, &root)
			return err
		}))
		elapsed = append(elapsed, time.Since(began))
		if len(report.Attempts) > 0 {
			reporting[report.Machine] = true
		}
		// Bulk launch transfers happen between control rounds.
		for _, offer := range reply.Offers {
			must(t, r.streamLaunch(t.Context(), report.Machine, report.Session, report.Ledger, offer, 0, io.Discard))
		}
		staged[report.Machine] = reply.Offers
		for _, d := range reply.Directives {
			if d.Action == contract.ActStart {
				p := d.Permit
				if p == nil || int(p.Ordinal) >= len(report.Staged) || report.Staged[p.Ordinal].Ref != d.Ref || report.Staged[p.Ordinal].Digest != p.Digest {
					t.Fatalf("start without matching staged version on %s", report.Machine)
				}
				if machine, ok := starts[d.Ref]; ok {
					t.Fatalf("duplicate start for %v on %s and %s", d.Ref, machine, report.Machine)
				}
				starts[d.Ref] = report.Machine
				held[report.Machine] = append(held[report.Machine], running(d.Ref))
			}
		}
		if i%100 == 9 {
			for _, op := range []command.Op{command.Tick, command.Plan} {
				applyEvent(t, r, command.Event{Op: op}, choices())
			}
		}
		if i%100 == 99 {
			must(t, r.data.Collect(t.Context()))
		}
	}
	if len(reporting) != 10 {
		t.Fatalf("%d machines received starts and %d reported running attempts", len(held), len(reporting))
	}
	slices.Sort(elapsed)
	t.Logf("local check-in median %s p99 %s max %s", elapsed[499], elapsed[990], elapsed[999])
	if elapsed[990] >= 50*time.Millisecond {
		t.Fatal("executor exhausted check-in budget")
	}
}
