package myce

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// For one release, routes and credentials of features removed under MY-69
// get a typed refusal that names the replacement instead of a bare 404/401.
func TestRemovedFeaturesAreRefusedByName(t *testing.T) {
	q, _ := fixture(t)
	api := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	t.Cleanup(api.Close)
	call := func(method, path, token string) (int, string) {
		t.Helper()
		req, _ := http.NewRequest(method, api.URL+path, strings.NewReader("{}"))
		req.Header.Set("Authorization", "Bearer "+token)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var body struct{ Code string }
		_ = json.NewDecoder(res.Body).Decode(&body)
		return res.StatusCode, body.Code
	}
	for _, tc := range []struct{ method, path, code string }{
		{"POST", "/api/production-leases", "production_lease_removed"},
		{"DELETE", "/api/production-leases/render/run-1", "production_lease_removed"},
		{"POST", "/api/files/result", "output_delivery_removed"},
		{"POST", "/api/credentials", "scoped_credential_removed"},
		{"DELETE", "/api/credentials/0123456789abcdef0123456789abcdef", "scoped_credential_removed"},
	} {
		if status, code := call(tc.method, tc.path, "test"); status != http.StatusGone || code != tc.code {
			t.Errorf("%s %s = %d %s, want 410 %s", tc.method, tc.path, status, code, tc.code)
		}
	}
	project := "myce_project_" + strings.Repeat("A", 43)
	if status, code := call("GET", "/api/status", project); status != http.StatusUnauthorized || code != "scoped_credential_removed" {
		t.Errorf("project token = %d %s, want 401 scoped_credential_removed", status, code)
	}
	if status, code := call("GET", "/api/status", "wrong"); status != http.StatusUnauthorized || code != "authentication_required" {
		t.Errorf("wrong token = %d %s, want 401 authentication_required", status, code)
	}
}
