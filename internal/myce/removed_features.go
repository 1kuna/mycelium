package myce

import (
	"encoding/json"
	"net/http"
	"strings"
)

// Features removed under MY-69 (docs/single-path.md items 5, 10, 13 and 16). For one release
// a spec, route or command that still names one is refused with a typed error
// that says what to use instead; delete this file the release after.

// RemovedProductionLease refuses production leases.
func RemovedProductionLease() *HTTPError {
	return &HTTPError{Status: http.StatusGone, Code: "production_lease_removed", Message: "production leases were removed; submit later stages ahead with after: so planned drains keep a host able to start them (docs/jobs.md)"}
}

const outputDeliveryRemoved = "output_delivery: async_nas was removed; outputs come back through the queue, fetched with myce result (docs/files.md)"

const modelEndpointRemoved = "the /v1 and /models endpoints, the model catalog and needs.model were removed; run the model server as a native sidecar of a job that declares model_snapshots (docs/services.md)"

// RemovedModelEndpoint refuses the catalog model endpoints and commands.
func RemovedModelEndpoint() *HTTPError {
	return &HTTPError{Status: http.StatusGone, Code: "model_endpoint_removed", Message: modelEndpointRemoved}
}

// RemovedOutputDelivery refuses the async_nas result reservation route.
func RemovedOutputDelivery() *HTTPError {
	return &HTTPError{Status: http.StatusGone, Code: "output_delivery_removed", Message: outputDeliveryRemoved}
}

// RemovedScopedCredential refuses a project token from `myce credential issue`.
func RemovedScopedCredential() *HTTPError {
	return &HTTPError{Status: http.StatusUnauthorized, Code: "scoped_credential_removed", Message: "scoped project credentials were removed; use the fleet credential (myce status --json works with it)"}
}

// removedScopedCredential recognises the retired project token's shape
// (myce_project_ and 43 base64url characters) so it gets a typed refusal.
func removedScopedCredential(token string) bool {
	encoded, ok := strings.CutPrefix(token, "myce_project_")
	return ok && len(encoded) == 43 && strings.Trim(encoded, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_") == ""
}

const reservationRemoved = "myce reserve and the reservation routes were removed; a job asks for its machine alone with advanced.exclusive: device or host, and the planner holds it (docs/jobs.md). Open reservations show in myce status and end with their job"

// RemovedReservation refuses `myce reserve` and the reservation routes.
// Reservations that extension check --reserve opens keep working.
func RemovedReservation() *HTTPError {
	return &HTTPError{Status: http.StatusGone, Code: "reservation_removed", Message: reservationRemoved}
}

// RemovedFencedControl refuses the fenced job-control routes and fields.
func RemovedFencedControl() *HTTPError {
	return &HTTPError{Status: http.StatusGone, Code: "fenced_control_removed", Message: "fenced job control and control_generation were removed; use POST /api/jobs/JOB/pause and /resume with if_revision set to the job's pause_revision, and POST /api/jobs/cancel to cancel by key (docs/jobs.md)"}
}

// removedFencedControl catches control_generation on /pause and /resume with
// any value, null included, before the request reaches the queue.
type removedFencedControl struct {
	ControlGeneration json.RawMessage `json:"control_generation"`
}

func (f removedFencedControl) refused(w http.ResponseWriter) bool {
	if f.ControlGeneration == nil {
		return false
	}
	respond(w, nil, RemovedFencedControl())
	return true
}

const hostOff = "use myce host off HOST [--device ID] and myce host on HOST [--device ID]: running work finishes, unstarted offers are withdrawn and production waits for the host (docs/operations.md)"

// RemovedHostControl refuses the host and device controls that myce host
// off|on replaced: drain, disable, resume, device disable|enable, exclusions,
// disable --stop and device clear-quarantine.
func RemovedHostControl(what string) *HTTPError {
	return &HTTPError{Status: http.StatusGone, Code: "host_control_removed", Message: what + " was removed; " + hostOff}
}

func (a API) registerRemovedFeatures(mux *requestMux) {
	gone := func(refusal func() *HTTPError) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			e := refusal()
			e.Status = http.StatusGone
			respond(w, nil, e)
		}
	}
	mux.HandleFunc("/api/production-leases", gone(RemovedProductionLease))
	mux.HandleFunc("/api/production-leases/{path...}", gone(RemovedProductionLease))
	mux.HandleFunc("POST /api/files/result", gone(RemovedOutputDelivery))
	for _, path := range []string{"POST /api/jobs/{id}/control/pause", "POST /api/jobs/{id}/control/resume", "POST /api/jobs/control/cancel-by-key"} {
		mux.HandleFunc(path, gone(RemovedFencedControl))
	}
	mux.HandleFunc("/api/exclusions", gone(func() *HTTPError { return RemovedHostControl("component exclusion") }))
	mux.HandleFunc("/api/exclusions/{path...}", gone(func() *HTTPError { return RemovedHostControl("component exclusion") }))
	mux.HandleFunc("/api/reservations", gone(RemovedReservation))
	mux.HandleFunc("/api/reservations/{path...}", gone(RemovedReservation))
	mux.HandleFunc("/api/credentials", gone(RemovedScopedCredential))
	mux.HandleFunc("/api/credentials/{id}", gone(RemovedScopedCredential))
	for _, path := range []string{"/v1/chat/completions", "/v1/completions", "/v1/embeddings", "/models/{name}/{path...}", "/api/models/{path...}", "/api/workers/resident/{id}/{path...}"} {
		mux.HandleFunc(path, gone(RemovedModelEndpoint))
	}
}
