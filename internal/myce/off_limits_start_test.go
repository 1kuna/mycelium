package myce

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// Production whose route an operator takes off limits waits like capacity,
// but never past an explicit cutoff and never in stopping forever (#2675).

func switchDevice(t *testing.T, q *Queue, host string, d MachineDevice, action string) {
	t.Helper()
	q.mu.Lock()
	revision := q.s.DeviceMaintenance[host][deviceMaintenanceKey(d.Platform, d.Identity)].Revision
	q.mu.Unlock()
	if _, err := q.ChangeDeviceMaintenance(host, DeviceMaintenanceRequest{Action: action, Platform: d.Platform, Identity: d.Identity, IfRevision: &revision}); err != nil {
		t.Fatal(err)
	}
}

func takeOffLimits(t *testing.T, q *Queue, m Machine, scope string) {
	t.Helper()
	if scope == "device" {
		switchDevice(t, q, hostID(&m), m.Devices[0], "disable")
		return
	}
	if _, err := q.ChangeHostMaintenance(hostID(&m), HostMaintenanceRequest{Action: "disable"}); err != nil {
		t.Fatal(err)
	}
}

func bringBack(t *testing.T, q *Queue, m Machine, scope string) {
	t.Helper()
	if scope == "device" {
		switchDevice(t, q, hostID(&m), m.Devices[0], "enable")
		return
	}
	if _, err := q.ChangeHostMaintenance(hostID(&m), HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
}

func checkinFor(t *testing.T, q *Queue, c *fakeClock, m Machine, d time.Duration) {
	t.Helper()
	for range int(d / time.Minute) {
		c.Advance(time.Minute)
		machineCheck(t, q, m)
	}
}

// singleRouteOffer offers one production job on a one-card host.
func singleRouteOffer(t *testing.T, q *Queue, s Spec) (Machine, *Job) {
	t.Helper()
	m := m3Machine()
	m.Devices = m.Devices[:1]
	machineCheck(t, q, m)
	queued := submit(t, q, s)
	offer := assignedJob(machineCheck(t, q, m))
	if offer == nil || offer.ID != queued.ID {
		t.Fatal("offer", offer)
	}
	return m, offer
}

func authorize(t *testing.T, q *Queue, j *Job) {
	t.Helper()
	if err := q.AuthorizeLaunch(HostLaunch{Kind: "batch", Machine: j.Machine, Session: j.Session, Key: j.ID, Attempt: fmt.Sprint(j.Attempt)}); err != nil {
		t.Fatal(err)
	}
}

// Round 1: the withdrawn offer's release is still pending at the generated
// deadline, before launch and after launch authorization. The job waits for
// the release, then waits queued for the route, then starts when it returns.
// A started attempt keeps running.
func TestOffLimitsWithdrawnOfferWaitsForRelease(t *testing.T) {
	for _, scope := range []string{"host", "device"} {
		for _, phase := range []string{"before-launch", "after-launch-before-start", "after-start"} {
			t.Run(scope+"/"+phase, func(t *testing.T) {
				q, c := fixture(t)
				m, offer := singleRouteOffer(t, q, spec("production"))
				launch := HostLaunch{Kind: "batch", Machine: offer.Machine, Session: offer.Session, Key: offer.ID, Attempt: fmt.Sprint(offer.Attempt)}
				if phase != "before-launch" {
					authorize(t, q, offer)
				}
				if phase == "after-start" {
					if err := q.Started(result(offer, true)); err != nil {
						t.Fatal(err)
					}
				}
				takeOffLimits(t, q, m, scope)
				if phase == "after-start" {
					reply := machineCheck(t, q, m, offer)
					if got := job(t, q, offer.ID); got.State != "running" || slices.ContainsFunc(reply.Attempts, func(a AttemptDirective) bool { return a.ID == offer.ID && a.Stop }) {
						t.Fatal("off limits stopped a started attempt", got.State, reply.Attempts)
					}
					return
				}
				if err := q.AuthorizeLaunch(launch); !errors.Is(err, ErrStale) {
					t.Fatal("late launch accepted", err)
				}
				if err := q.Started(result(offer, true)); !errors.Is(err, ErrStale) {
					t.Fatal("late Started accepted", err)
				}
				checkinFor(t, q, c, m, 12*time.Minute)
				if got := job(t, q, offer.ID); got.State != "stopping" || !got.StartCapacityWaiting {
					t.Fatal("production failed before the withdrawn offer's release", got.State, got.Reason)
				}
				finishInterrupted(t, q, offer)
				checkinFor(t, q, c, m, 12*time.Minute)
				if got := job(t, q, offer.ID); got.State != "queued" {
					t.Fatal("production failed waiting for the route after release", got.State, got.Reason)
				}
				bringBack(t, q, m, scope)
				if again := assignedJob(machineCheck(t, q, m)); again == nil || again.ID != offer.ID || again.Attempt != 2 {
					t.Fatal("production did not start when the route came back", again)
				}
			})
		}
	}
}

// Round 1: the offer is released promptly. A host or the only card stays off
// past the generated window; production waits and starts when it returns.
func TestOffLimitsOnlyRouteProductionWaits(t *testing.T) {
	for _, scope := range []string{"host", "device"} {
		t.Run(scope, func(t *testing.T) {
			q, c := fixture(t)
			m, offer := singleRouteOffer(t, q, spec("production"))
			takeOffLimits(t, q, m, scope)
			finishInterrupted(t, q, offer)
			checkinFor(t, q, c, m, 2*MaxProductionStartWindow)
			if got := job(t, q, offer.ID); got.State != "queued" || !got.StartCapacityWaiting {
				t.Fatal("production failed while its only route was off", got.State, got.Reason)
			}
			bringBack(t, q, m, scope)
			if again := assignedJob(machineCheck(t, q, m)); again == nil || again.ID != offer.ID {
				t.Fatal("production did not start when the route came back", again)
			}
		})
	}
}

// Round 2: once the route is back, a release that never arrives is resolved
// by the start-deadline path within the relative budget, and give_up_at binds.
func TestOffLimitsUnacknowledgedReleaseAfterRouteReturns(t *testing.T) {
	for _, scope := range []string{"host", "device"} {
		t.Run(scope, func(t *testing.T) {
			q, c := fixture(t)
			s := spec("production")
			at := c.Now().Add(5 * time.Minute)
			s.GiveUpAt = &at
			m, offer := singleRouteOffer(t, q, s)
			authorize(t, q, offer)
			takeOffLimits(t, q, m, scope)
			bringBack(t, q, m, scope)
			checkinFor(t, q, c, m, ProductionStartTimeout.Round(time.Minute)+time.Minute)
			got := job(t, q, offer.ID)
			if got.State != "failed" || got.StartCapacityWaiting || !strings.Contains(got.Reason, "production start deadline exceeded") {
				t.Fatal("unacknowledged release outlived the relative window", got.State, got.Reason)
			}
			host, err := q.HostMaintenanceStatus(hostID(&m))
			if err != nil || len(host.PendingReleases) != 1 {
				t.Fatal("failed start dropped the release custody", host.PendingReleases, err)
			}
		})
	}
}

// While the route stays off, explicit cutoffs still bind a withdrawn offer, and
// a release that never arrives ends at MaxProductionStartWindow, not never.
func TestOffLimitsReleaseWaitIsBounded(t *testing.T) {
	for _, scope := range []string{"host", "device"} {
		t.Run(scope+"/give_up_at", func(t *testing.T) {
			q, c := fixture(t)
			s := spec("production")
			at := c.Now().Add(5 * time.Minute)
			s.GiveUpAt = &at
			m, offer := singleRouteOffer(t, q, s)
			takeOffLimits(t, q, m, scope)
			checkinFor(t, q, c, m, 6*time.Minute)
			if got := job(t, q, offer.ID); got.State != "failed" || !strings.HasPrefix(got.Reason, "give-up time reached") {
				t.Fatal("give_up_at did not bind a withdrawn offer", got.State, got.Reason)
			}
		})
		t.Run(scope+"/start_by", func(t *testing.T) {
			q, c := fixture(t)
			s := spec("production")
			at := c.Now().Add(5 * time.Minute)
			s.StartBy = &at
			m, offer := singleRouteOffer(t, q, s)
			takeOffLimits(t, q, m, scope)
			checkinFor(t, q, c, m, 6*time.Minute)
			if got := job(t, q, offer.ID); got.State != "failed" || !strings.Contains(got.Reason, "production start deadline exceeded") {
				t.Fatal("start_by did not bind a withdrawn offer", got.State, got.Reason)
			}
		})
		t.Run(scope+"/release never arrives", func(t *testing.T) {
			q, c := fixture(t)
			m, offer := singleRouteOffer(t, q, spec("production"))
			takeOffLimits(t, q, m, scope)
			checkinFor(t, q, c, m, MaxProductionStartWindow-time.Minute)
			if got := job(t, q, offer.ID); got.State != "stopping" {
				t.Fatal("release wait ended early", got.State, got.Reason)
			}
			checkinFor(t, q, c, m, 2*time.Minute)
			got := job(t, q, offer.ID)
			if got.State != "failed" || got.StartCapacityWaiting || !strings.Contains(got.Reason, "release pending") {
				t.Fatal("stopping outlived the release bound", got.State, got.Reason)
			}
		})
	}
	// Queued work: an explicit start_by binds while the host is off.
	q, c := fixture(t)
	m := m3Machine()
	machineCheck(t, q, m)
	at := c.Now().Add(time.Minute)
	s := spec("production")
	s.StartBy = &at
	j := submit(t, q, s)
	takeOffLimits(t, q, m, "host")
	c.Advance(2 * time.Minute)
	machineCheck(t, q, m)
	if got := job(t, q, j.ID); got.State != "failed" {
		t.Fatal("absolute start_by did not expire", got.State, got.Reason)
	}
}

// give_up_at and an explicit start_by bind a withdrawn offer whether or not its
// window is paused, including after the route returns and the window rearms.
func TestOffLimitsCutoffsBindOnEveryPath(t *testing.T) {
	for _, scope := range []string{"host", "device"} {
		t.Run(scope+"/route returns just before give_up_at", func(t *testing.T) {
			q, c := fixture(t)
			s := spec("production")
			giveUp := c.Now().Add(5 * time.Minute)
			s.GiveUpAt = &giveUp
			m, offer := singleRouteOffer(t, q, s)
			authorize(t, q, offer)
			takeOffLimits(t, q, m, scope)
			checkinFor(t, q, c, m, 4*time.Minute)
			bringBack(t, q, m, scope)
			if got := job(t, q, offer.ID); got.State != "stopping" {
				t.Fatalf("expected pending release before give_up_at, got %s: %s", got.State, got.Reason)
			}
			checkinFor(t, q, c, m, time.Minute)
			if got := job(t, q, offer.ID); got.State != "failed" || !strings.HasPrefix(got.Reason, "give-up time reached") {
				t.Errorf("at give_up_at: state=%s start_by=%s reason=%q", got.State, got.Spec.StartBy, got.Reason)
			}
		})
		t.Run(scope+"/give_up_at before explicit start_by", func(t *testing.T) {
			q, c := fixture(t)
			s := spec("production")
			giveUp := c.Now().Add(time.Minute)
			startBy := giveUp.Add(4 * time.Minute)
			s.GiveUpAt, s.StartBy = &giveUp, &startBy
			m, offer := singleRouteOffer(t, q, s)
			authorize(t, q, offer)
			takeOffLimits(t, q, m, scope)
			checkinFor(t, q, c, m, time.Minute)
			if got := job(t, q, offer.ID); got.State != "failed" || !strings.HasPrefix(got.Reason, "give-up time reached") {
				t.Errorf("at give_up_at: state=%s start_by=%s reason=%q", got.State, got.Spec.StartBy, got.Reason)
			}
		})
	}
}

// The one-hour pause bound runs from the stop request; a route that returns
// after it cannot give the release a fresh window.
func TestOffLimitsReturnAfterBoundDoesNotRearm(t *testing.T) {
	for _, scope := range []string{"host", "device"} {
		t.Run(scope, func(t *testing.T) {
			q, c := fixture(t)
			m, offer := singleRouteOffer(t, q, spec("production"))
			authorize(t, q, offer)
			takeOffLimits(t, q, m, scope)
			checkinFor(t, q, c, m, 59*time.Minute)
			c.Advance(59 * time.Second)
			machineCheck(t, q, m)
			c.Advance(2 * time.Second)
			bringBack(t, q, m, scope)
			if got := job(t, q, offer.ID); got.State != "failed" || !strings.Contains(got.Reason, "release pending") {
				t.Errorf("after 1h with release still pending: state=%s start_by=%s reason=%q", got.State, got.Spec.StartBy, got.Reason)
			}
		})
	}
}
