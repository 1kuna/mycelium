package myce

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

// A fleet upgrade waits rather than drain the only host of a queued
// production stage. Hosts that cannot start it drain freely.
func TestProductionDrainBlockerNamesTheOnlyHostOfQueuedProductionStage(t *testing.T) {
	q, c, workers := fleetFixture(t, "queue-host", "gpu-host", "other-host")
	gpu := workers[0]
	gpu.GPU = "cuda"
	gpu.CapabilityProfile.Accelerators[0].Type = "cuda"
	check(t, q, gpu, nil)
	s := spec("production")
	s.Needs.Platform = Platform{Required: []string{"cuda"}}
	start := c.Now().Add(time.Hour)
	s.StartBy = &start
	j := submit(t, q, s)
	q.mu.Lock()
	gpuBlocker, otherBlocker := q.productionDrainBlocker("gpu-host"), q.productionDrainBlocker("other-host")
	q.mu.Unlock()
	if !strings.Contains(gpuBlocker, j.ID) || otherBlocker != "" {
		t.Fatal("drain blocker", gpuBlocker, otherBlocker)
	}
}

// One release: the previous release's operator drain and disable --stop are
// refused with a typed error naming host off; an owned drain still works.
func TestRemovedHostControlsRefused(t *testing.T) {
	q, _ := fixture(t)
	m := machine("one", "fake", "host-one")
	check(t, q, m, nil)
	for _, request := range []HostMaintenanceRequest{{Action: "drain"}, {Action: "drain", Reason: "x"}, {Action: "disable", Stop: true}} {
		var refusal *HTTPError
		if _, err := q.ChangeHostMaintenance("host-one", request); !errors.As(err, &refusal) || refusal.Status != http.StatusGone || refusal.Code != "host_control_removed" || !strings.Contains(refusal.Message, "myce host off") {
			t.Fatal("removed control not refused", request, err)
		}
	}
	if q.maintenanceBlocked("host-one") {
		t.Fatal("refused control changed policy")
	}
	if _, err := q.ChangeHostMaintenance("host-one", HostMaintenanceRequest{Action: "drain", DrainOwner: "upgrade-1"}); err != nil {
		t.Fatal("owned drain refused", err)
	}
}
