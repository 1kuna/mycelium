package myce

import "net/http"

// Features removed under MY-69 (docs/single-path.md item 5). For one release
// a spec, route or command that still names one is refused with a typed error
// that says what to use instead; delete this file the release after.

// RemovedProductionLease refuses production leases.
func RemovedProductionLease() *HTTPError {
	return &HTTPError{Status: http.StatusGone, Code: "production_lease_removed", Message: "production leases were removed; submit later stages ahead with after: so planned drains keep a host able to start them (docs/jobs.md)"}
}

const outputDeliveryRemoved = "output_delivery: async_nas was removed; outputs come back through the queue, fetched with myce result (docs/files.md)"

// RemovedOutputDelivery refuses the async_nas result reservation route.
func RemovedOutputDelivery() *HTTPError {
	return &HTTPError{Status: http.StatusGone, Code: "output_delivery_removed", Message: outputDeliveryRemoved}
}

func (a API) registerRemovedFeatures(mux *requestMux) {
	gone := func(refusal func() *HTTPError) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { respond(w, nil, refusal()) }
	}
	mux.HandleFunc("/api/production-leases", gone(RemovedProductionLease))
	mux.HandleFunc("/api/production-leases/{path...}", gone(RemovedProductionLease))
	mux.HandleFunc("POST /api/files/result", gone(RemovedOutputDelivery))
}
