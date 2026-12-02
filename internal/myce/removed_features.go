package myce

import (
	"net/http"
	"os"
	"strings"
)

// Features removed under MY-69 (docs/single-path.md item 5). For one release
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

// configuredProjectCredential refuses a client whose environment still
// configures a project credential file, instead of falling back to fleet
// authority. Every CLI resolver calls it first: ClientAuthority.Client
// (and resolve behind it), ClientAuthority.OwnerClient and
// ForegroundWorkerClient. A token's shape is never a reason to refuse: an
// operator may choose a fleet token that looks like a project token.
func configuredProjectCredential() error {
	if os.Getenv("MYCE_PROJECT_TOKEN_FILE") == "" {
		return nil
	}
	return &HTTPError{Status: http.StatusUnauthorized, Code: "scoped_credential_removed", Message: "scoped project credentials were removed; unset MYCE_PROJECT_TOKEN_FILE and use the fleet credential: MYCE_TOKEN or the installed authority"}
}

// removedScopedCredential recognises the retired project token's shape
// (myce_project_ and 43 base64url characters) so it gets a typed refusal.
func removedScopedCredential(token string) bool {
	encoded, ok := strings.CutPrefix(token, "myce_project_")
	return ok && len(encoded) == 43 && strings.Trim(encoded, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_") == ""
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
	mux.HandleFunc("/api/credentials", gone(RemovedScopedCredential))
	mux.HandleFunc("/api/credentials/{id}", gone(RemovedScopedCredential))
	for _, path := range []string{"/v1/chat/completions", "/v1/completions", "/v1/embeddings", "/models/{name}/{path...}", "/api/models/{path...}", "/api/workers/resident/{id}/{path...}"} {
		mux.HandleFunc(path, gone(RemovedModelEndpoint))
	}
}
