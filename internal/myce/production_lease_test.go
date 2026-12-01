package myce

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Two hosts; only "gpu-host" has the accelerator a production stage needs.
func productionLeaseFleet(t *testing.T) (*Queue, *fakeClock, Machine, Machine) {
	t.Helper()
	q, c, workers := fleetFixture(t, "queue-host", "gpu-host", "other-host")
	gpu, other := workers[0], workers[1]
	gpu.GPU = "cuda"
	gpu.CapabilityProfile.Accelerators[0].Type = "cuda"
	check(t, q, gpu, nil)
	return q, c, gpu, other
}

func cudaStage() ProductionStage {
	return ProductionStage{Needs: ResourceNeeds{MemoryGB: 8, Platform: Platform{Required: []string{"cuda"}}}}
}

func productionWorkOpen(err error) bool {
	var refusal *HTTPError
	return errors.As(err, &refusal) && refusal.Status == http.StatusConflict && refusal.Code == "production_work_open"
}

func TestProductionLeaseRefusesDrainOfOnlyEligibleHostUntilExpiry(t *testing.T) {
	q, c, _, _ := productionLeaseFleet(t)
	mux := newRequestMux()
	API{Queue: q}.registerFleetUpgrade(mux)
	call := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		return w
	}
	if w := call("POST", "/api/production-leases", `{"project":"render","key":"run-7","ttl":"0s"}`); w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "production_lease_invalid") {
		t.Fatal("non-expiring lease accepted", w.Code, w.Body.String())
	}
	stage, _ := json.Marshal(cudaStage())
	if w := call("POST", "/api/production-leases", `{"project":"render","key":"run-7","ttl":"2h","stages":[`+string(stage)+`]}`); w.Code != http.StatusOK {
		t.Fatal("open lease", w.Code, w.Body.String())
	}
	var listed struct{ Leases []ProductionLease }
	if w := call("GET", "/api/production-leases", ""); json.Unmarshal(w.Body.Bytes(), &listed) != nil || len(listed.Leases) != 1 || !listed.Leases[0].ExpiresAt.Equal(c.Now().Add(2*time.Hour)) {
		t.Fatal("lease not listed", w.Body.String())
	}

	if _, err := q.ChangeHostMaintenance("gpu-host", HostMaintenanceRequest{Action: "drain"}); !productionWorkOpen(err) || !strings.Contains(err.Error(), "run-7") {
		t.Fatal("drain stranded the lease's only host", err)
	}
	if q.maintenanceBlocked("gpu-host") {
		t.Fatal("refused drain changed policy")
	}
	if status, _ := q.HostMaintenanceStatus("gpu-host"); !strings.Contains(status.ProductionBlocker, "project render") {
		t.Fatal("host status hides the blocker", status.ProductionBlocker)
	}
	// Hosts that cannot start the declared stage are unaffected.
	if _, err := q.ChangeHostMaintenance("other-host", HostMaintenanceRequest{Action: "drain"}); err != nil {
		t.Fatal(err)
	}
	// Renewal moves the expiry; the lease still ends on its own.
	c.Advance(time.Hour)
	if _, err := q.OpenProductionLease(ProductionLeaseRequest{Project: "render", Key: "run-7", TTL: "30m", Stages: []ProductionStage{cudaStage()}}); err != nil {
		t.Fatal(err)
	}
	c.Advance(29 * time.Minute)
	if _, err := q.ChangeHostMaintenance("gpu-host", HostMaintenanceRequest{Action: "drain"}); !productionWorkOpen(err) {
		t.Fatal("renewed lease expired early", err)
	}
	c.Advance(time.Minute)
	if _, err := q.ChangeHostMaintenance("gpu-host", HostMaintenanceRequest{Action: "drain"}); err != nil {
		t.Fatal("expired lease still blocks", err)
	}
	fleetTick(t, q)
	if len(q.s.ProductionLeases) != 0 {
		t.Fatal("expired lease retained", q.s.ProductionLeases)
	}
	// Closing is idempotent.
	if w := call("DELETE", "/api/production-leases/render/run-7", ""); w.Code != http.StatusOK {
		t.Fatal("close", w.Code, w.Body.String())
	}
}
