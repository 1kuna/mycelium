package myce

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

// A queued production stage whose only eligible host is drained would fail
// at its start deadline, so the drain is refused until another host could
// start it. Hosts that cannot start it drain freely.
func TestProductionDrainRefusedForOnlyHostOfQueuedProductionStage(t *testing.T) {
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

	var refusal *HTTPError
	if _, err := q.ChangeHostMaintenance("gpu-host", HostMaintenanceRequest{Action: "drain"}); !errors.As(err, &refusal) || refusal.Status != http.StatusConflict || refusal.Code != "production_work_open" || !strings.Contains(err.Error(), j.ID) {
		t.Fatal("drain stranded the stage's only host", err)
	}
	if q.maintenanceBlocked("gpu-host") {
		t.Fatal("refused drain changed policy")
	}
	if _, err := q.ChangeHostMaintenance("other-host", HostMaintenanceRequest{Action: "drain"}); err != nil {
		t.Fatal(err)
	}
}
