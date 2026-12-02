package myce

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

func fleetQueueAuthorized(r *http.Request, token string) bool {
	// Keep the existing owner bearer and browser Basic authentication.
	credential := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if r.Method == http.MethodGet && (r.URL.Path == "/" || r.URL.Path == "/api/status") {
		if user, password, ok := r.BasicAuth(); ok && user == "myce" {
			credential = password
		}
	}
	return token != "" && subtle.ConstantTimeCompare([]byte(credential), []byte(token)) == 1
}

func queueAuthenticationRequired() *HTTPError {
	return &HTTPError{Status: http.StatusUnauthorized, Code: "authentication_required", Message: rejectionMessages["authentication_required"]}
}

func authenticateQueueRequest(r *http.Request, token string) error {
	if fleetQueueAuthorized(r, token) {
		return nil
	}
	if token, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); bearer && removedScopedCredential(token) {
		return RemovedScopedCredential()
	}
	return queueAuthenticationRequired()
}
