package myce

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPrivacyStatusBrowserAuthUsesFleetToken(t *testing.T) {
	q, _ := fixture(t)
	h := API{Queue: q, Token: "test"}.Handler()
	for _, path := range []string{"/", "/api/status"} {
		req := httptest.NewRequest("GET", path, nil)
		req.SetBasicAuth("myce", "test")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != 200 {
			t.Fatal("browser fleet-token authentication failed")
		}
		if strings.Contains(w.Body.String(), "Bearer test") {
			t.Fatal("token embedded in status")
		}
	}
}
