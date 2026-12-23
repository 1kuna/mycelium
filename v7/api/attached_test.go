package api

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

// An attached computer's own credential does what its worker needs for
// itself, over TLS, and nothing else. A removed one does nothing at all.
func TestAttachedMachineReach(t *testing.T) {
	pass := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(299) })
	h := Handler(newFake(), fakeBlobs{}, Options{Token: token, Attach: pass, Fleet: pass,
		Attached: func(_ context.Context, bearer string) (string, bool) {
			switch bearer {
			case "mine":
				return "m1", false
			case "removed":
				return "m1", true
			}
			return "", false
		}})
	const open, shut = true, false
	sha := strings.Repeat("a", 64)
	for _, c := range []struct {
		method, path, body string
		open               bool
	}{
		{"GET", "/api/ping", "", open},
		{"GET", "/api/attach/self", "", open},
		{"DELETE", "/api/attach/self", "", open},
		{"POST", "/api/workers/checkin", `{"machine":"m1"}`, open},
		{"POST", "/api/workers/m1/leave", `{"now":true}`, open},
		{"GET", "/api/files/blobs/" + sha, "", open},
		{"POST", "/api/files/holdings", `{"machine":"m1"}`, open},

		{"POST", "/api/workers/checkin", `{"machine":"m2"}`, shut},
		{"POST", "/api/workers/sleep", `{"machine":"m2"}`, shut},
		{"POST", "/api/workers/m2/leave", `{"now":true}`, shut},
		{"POST", "/api/workers/m2/leave", `{"now":true,"machine":"m1"}`, shut},
		{"GET", "/api/status", "", shut},
		{"POST", "/api/jobs", `{"machine":"m1"}`, shut},
		{"GET", "/api/jobs/x", "", shut},
		{"POST", "/api/jobs/x/cancel", "", shut},
		{"POST", "/api/files/holdings", `{"machine":"m2"}`, shut},
		{"GET", "/api/files/holdings", "", shut},
		{"GET", "/api/bodies", "", shut},
		{"POST", "/api/bodies", `{"machine":"m2"}`, shut},
		{"DELETE", "/api/bodies", `{"machine":"m2"}`, shut},
		{"POST", "/api/invites", "", shut},
		{"GET", "/api/attach/pending", "", shut},
		{"POST", "/api/attach/approve", `{"code":"12345678"}`, shut},
		{"POST", "/api/attach/remove", `{"machine":"m2"}`, shut},
		{"POST", "/api/files/environment-images/x", "", shut},
	} {
		ask := func(bearer string, secure bool) (int, string) {
			r := httptest.NewRequest(c.method, c.path, strings.NewReader(c.body))
			r.Header.Set("Authorization", "Bearer "+bearer)
			r.Header.Set(contract.WorkerProtocolHeader, contract.WorkerProtocol)
			if secure {
				r.TLS = &tls.ConnectionState{}
			} else {
				r.TLS = nil
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			return w.Code, w.Body.String()
		}
		if s, body := ask("mine", true); (s != 401) != c.open {
			t.Errorf("%s %s %s: %d %s", c.method, c.path, c.body, s, body)
		}
		if s, _ := ask("mine", false); s != 401 {
			t.Errorf("%s %s without TLS: %d", c.method, c.path, s)
		}
		if s, body := ask("removed", true); s != 401 || !strings.Contains(body, contract.CodeMachineRemoved) {
			t.Errorf("%s %s after removal: %d %s", c.method, c.path, s, body)
		}
	}
}
