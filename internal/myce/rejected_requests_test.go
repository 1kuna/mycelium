package myce

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRejectedRequestsUseGenericErrorsAndAppearInStatus(t *testing.T) {
	q, _ := fixture(t)
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()

	request := func(method, path string, body string) (int, map[string]any) {
		t.Helper()
		req, err := http.NewRequest(method, server.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer test")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var got map[string]any
		if err := json.NewDecoder(res.Body).Decode(&got); err != nil {
			t.Fatal(err)
		}
		return res.StatusCode, got
	}

	status, body := request(http.MethodGet, "/v1/chat/completions", "")
	if status != http.StatusNotFound || body["code"] != "route_unknown" {
		t.Fatalf("removed route = %d %#v", status, body)
	}
	for _, tc := range []struct {
		name, body, field string
	}{
		{name: "output delivery", body: `{"output_delivery":"async_nas"}`, field: "output_delivery"},
		{name: "docker", body: `{"run":{"command":["true"],"docker":true}}`, field: "docker"},
		{name: "needs model", body: `{"needs":{"model":"old-model"}}`, field: "model"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, body := request(http.MethodPost, "/api/jobs", tc.body)
			if status != http.StatusBadRequest || body["code"] != "request_invalid" || body["error"] != rejectionMessages["request_invalid"] || body["field"] != tc.field {
				t.Fatalf("removed field = %d %#v", status, body)
			}
		})
	}
	status, body = request(http.MethodPost, "/api/jobs", `{"name":"nested-model","project":"test","priority":"experiment","run":{"command":["true"],"env":{"model":"nested"}},"needs":{"platform":"any"}}`)
	if status != http.StatusOK {
		t.Fatalf("nested model rejected = %d %#v", status, body)
	}

	var statusView CompactStatus
	requestJSON := func() {
		req, _ := http.NewRequest(http.MethodGet, server.URL+"/api/status", nil)
		req.Header.Set("Authorization", "Bearer test")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if err := json.NewDecoder(res.Body).Decode(&statusView); err != nil {
			t.Fatal(err)
		}
	}
	requestJSON()
	if len(statusView.RejectedRequests) != 4 {
		t.Fatalf("rejected requests = %#v", statusView.RejectedRequests)
	}
	if statusView.RejectedRequests[0].Route != "GET /v1/chat/completions" || statusView.RejectedRequests[0].Field != "" ||
		statusView.RejectedRequests[1].Route != "POST /api/jobs" || statusView.RejectedRequests[1].Field != "docker" ||
		statusView.RejectedRequests[2].Route != "POST /api/jobs" || statusView.RejectedRequests[2].Field != "model" ||
		statusView.RejectedRequests[3].Route != "POST /api/jobs" || statusView.RejectedRequests[3].Field != "output_delivery" ||
		statusView.RejectedRequests[0].Count != 1 || statusView.RejectedRequests[1].Count != 1 ||
		statusView.RejectedRequests[2].Count != 1 || statusView.RejectedRequests[3].Count != 1 {
		t.Fatalf("counts = %#v", statusView.RejectedRequests)
	}
}
