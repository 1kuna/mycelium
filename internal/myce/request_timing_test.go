package myce

import (
	"fmt"
	"log"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const testLatencyBurst = 256
const testRouteBurst = 128

func TestRequestTimingEarlyRouteLabels(t *testing.T) {
	q, _ := fixture(t)
	h := API{Queue: q, Token: "secret"}.Handler()
	for _, tc := range []struct{ method, path, token, route string }{
		{"POST", "/api/jobs", "wrong", "POST /api/jobs"},
		{"POST", "/api/workers/started", "secret", "POST /api/workers/started"},
		{"POST", "/api/invites/redeem", "", "/api/invites/redeem"},
	} {
		r := httptest.NewRequest(tc.method, tc.path, nil)
		r.Header.Set("Authorization", "Bearer "+tc.token)
		h.ServeHTTP(httptest.NewRecorder(), r)
		found := false
		for _, s := range q.requestLatencies.snapshot() {
			if s.Route == tc.route {
				found = true
			}
		}
		if !found {
			t.Fatalf("route %s lost: %+v", tc.route, q.requestLatencies.snapshot())
		}
	}
}

type delayedRequestResponse struct{ *httptest.ResponseRecorder }

func (w delayedRequestResponse) WriteHeader(status int) {
	<-time.After(1100 * time.Millisecond)
	w.ResponseRecorder.WriteHeader(status)
}

func TestRequestTimingConnectRedirectPrivacy(t *testing.T) {
	q, _ := fixture(t)
	var logs testLogBuffer
	old := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(old)
	h := API{Queue: q, Token: "secret"}.Handler()
	for i := 0; i < testRouteBurst+5; i++ {
		// Both early unauthenticated responses and authenticated mux dispatch can
		// obtain concrete redirect paths. Neither may enter the route table.
		for _, token := range []string{"wrong", "secret"} {
			r := httptest.NewRequest("CONNECT", fmt.Sprintf("http://queue/models/private-model-%d", i), nil)
			r.Header.Set("Authorization", "Bearer "+token)
			h.ServeHTTP(httptest.NewRecorder(), r)
		}
	}
	summary := q.requestLatencies.snapshot()
	if len(summary) != 1 || summary[0].Route != "unmatched" {
		t.Fatal(summary)
	}
	r := httptest.NewRequest("CONNECT", "http://queue/models/private-model-slow", nil)
	r.Header.Set("Authorization", "Bearer secret")
	h.ServeHTTP(delayedRequestResponse{httptest.NewRecorder()}, r)
	if line := logs.String(); strings.Contains(line, "private-model") || !strings.Contains(line, `event=slow_request route="unmatched"`) {
		t.Fatal(line)
	}
	r = httptest.NewRequest("GET", "/api/jobs/missing", nil)
	r.Header.Set("Authorization", "Bearer secret")
	h.ServeHTTP(httptest.NewRecorder(), r)
	summary = q.requestLatencies.snapshot()
	if len(summary) != 2 || summary[0].Route != "GET /api/jobs/{id}" {
		t.Fatal("legitimate route blocked by CONNECT traffic", summary)
	}
}
