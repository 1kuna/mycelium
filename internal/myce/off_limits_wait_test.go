package myce

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

// Review of #2666: production must wait, not fail its relative start window,
// while its only host or card is off, including while the offer that off
// withdrew is still being released. An absolute start_by still binds.
func TestOffLimitsProductionWaitsThroughWithdrawal(t *testing.T) {
	for _, scope := range []string{"host", "device"} {
		for _, phase := range []string{"before-launch", "after-launch-before-start", "after-start", "prompt-release"} {
			t.Run(scope+"/"+phase, func(t *testing.T) {
				q, c := fixture(t)
				m := m3Machine()
				m.Devices = m.Devices[:1]
				machineCheck(t, q, m)
				queued := submit(t, q, spec("production"))
				offer := assignedJob(machineCheck(t, q, m))
				if offer == nil || offer.ID != queued.ID {
					t.Fatal("offer", offer)
				}
				launch := HostLaunch{Kind: "batch", Machine: offer.Machine, Session: offer.Session, Key: offer.ID, Attempt: fmt.Sprint(offer.Attempt)}
				if phase == "after-launch-before-start" || phase == "after-start" {
					if err := q.AuthorizeLaunch(launch); err != nil {
						t.Fatal("authorize before off", err)
					}
				}
				if phase == "after-start" {
					if err := q.Started(result(offer, true)); err != nil {
						t.Fatal("start before off", err)
					}
				}
				if scope == "host" {
					if _, err := q.ChangeHostMaintenance(hostID(&m), HostMaintenanceRequest{Action: "disable"}); err != nil {
						t.Fatal(err)
					}
				} else {
					switchDevice(t, q, hostID(&m), m.Devices[0], "disable")
				}
				if phase == "after-start" {
					reply := machineCheck(t, q, m, offer)
					if got := job(t, q, offer.ID); got.State != "running" || slices.ContainsFunc(reply.Attempts, func(a AttemptDirective) bool { return a.ID == offer.ID && a.Stop }) {
						t.Fatal("off stopped an acknowledged attempt", got.State, reply.Attempts)
					}
					return
				}
				if phase == "prompt-release" {
					finishInterrupted(t, q, offer)
				} else {
					if err := q.AuthorizeLaunch(launch); !errors.Is(err, ErrStale) {
						t.Fatal("late launch accepted", err)
					}
					if err := q.Started(result(offer, true)); !errors.Is(err, ErrStale) {
						t.Fatal("late Started accepted", err)
					}
					for range 12 {
						c.Advance(time.Minute)
						machineCheck(t, q, m)
					}
					if got := job(t, q, offer.ID); got.State == "failed" {
						t.Fatal("production failed before the withdrawn offer was released:", got.Reason)
					}
					finishInterrupted(t, q, offer)
				}
				for range 3 * int(MaxProductionStartWindow/time.Minute) {
					c.Advance(time.Minute)
					machineCheck(t, q, m)
				}
				if got := job(t, q, offer.ID); got.State != "queued" {
					t.Fatal("production did not wait while off", got.State, got.Reason)
				}
				if scope == "host" {
					if _, err := q.ChangeHostMaintenance(hostID(&m), HostMaintenanceRequest{Action: "resume"}); err != nil {
						t.Fatal(err)
					}
				} else {
					switchDevice(t, q, hostID(&m), m.Devices[0], "enable")
				}
				if again := assignedJob(machineCheck(t, q, m)); again == nil || again.ID != offer.ID {
					t.Fatal("production was not offered again once on", again)
				}
			})
		}
	}
}

// An absolute start_by is the caller's cutoff and still applies while off.
func TestOffLimitsExplicitProductionCutoffStillApplies(t *testing.T) {
	q, c := fixture(t)
	m := m3Machine()
	machineCheck(t, q, m)
	at := c.Now().Add(time.Minute)
	s := spec("production")
	s.StartBy = &at
	j := submit(t, q, s)
	if _, err := q.ChangeHostMaintenance(hostID(&m), HostMaintenanceRequest{Action: "disable"}); err != nil {
		t.Fatal(err)
	}
	c.Advance(2 * time.Minute)
	machineCheck(t, q, m)
	if got := job(t, q, j.ID); got.State != "failed" {
		t.Fatal("absolute start_by did not expire", got.State, got.Reason)
	}
}
