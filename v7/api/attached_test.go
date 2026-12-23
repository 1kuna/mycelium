package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

// An approved computer's key opens what the fleet token opens. Only the
// desk hears which computer it was, never from the request itself, and a
// removed key opens nothing.
func TestAttachedMachineIsAMember(t *testing.T) {
	named := ""
	desk := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		named = r.Header.Get(attachedHeader)
		w.WriteHeader(299)
	})
	h := Handler(newFake(), fakeBlobs{}, Options{Token: token, Attach: desk, Fleet: desk,
		Attached: func(_ context.Context, bearer string) (string, bool) {
			switch bearer {
			case "mine":
				return "m1", false
			case "removed":
				return "m1", true
			}
			return "", false
		}})
	for _, route := range []string{
		"GET /api/ping", "GET /api/attach/self", "GET /api/attach/pending", "GET /api/status", "GET /api/jobs/x",
		"POST /api/jobs", "POST /api/workers/checkin", "POST /api/workers/donor", "GET /api/hosts/m1/maintenance",
		"POST /api/files/holdings", "GET /api/files/holders/" + strings.Repeat("a", 64), "PUT /api/files/environment-images/x",
	} {
		method, path, _ := strings.Cut(route, " ")
		ask := func(bearer string) (int, string) {
			named = ""
			r := httptest.NewRequest(method, path, strings.NewReader(`{"machine":"m1"}`))
			r.Header.Set("Authorization", "Bearer "+bearer)
			r.Header.Set(contract.WorkerProtocolHeader, contract.WorkerProtocol)
			r.Header.Set(attachedHeader, "forged")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if named == "forged" {
				t.Errorf("%s believed the name the request gave itself", route)
			}
			return w.Code, w.Body.String()
		}
		fleet, _ := ask(token)
		if mine, body := ask("mine"); mine != fleet || mine == 401 {
			t.Errorf("%s: %d %s, and the fleet token gets %d", route, mine, body, fleet)
		}
		if s, body := ask("removed"); s != 401 || !strings.Contains(body, contract.CodeMachineRemoved) {
			t.Errorf("%s after removal: %d %s", route, s, body)
		}
		if s, _ := ask("stranger"); s != 401 {
			t.Errorf("%s for a stranger: %d", route, s)
		}
	}
	r := httptest.NewRequest("GET", "/api/attach/self", nil)
	r.Header.Set("Authorization", "Bearer mine")
	h.ServeHTTP(httptest.NewRecorder(), r)
	if named != "m1" {
		t.Errorf("the desk heard %q, want m1", named)
	}
}
