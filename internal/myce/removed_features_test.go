package myce

import (
	"bytes"
	"encoding/json"
	"errors"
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
		{"POST", "/v1/chat/completions", "model_endpoint_removed"},
		{"POST", "/v1/embeddings", "model_endpoint_removed"},
		{"POST", "/models/speech/transcribe", "model_endpoint_removed"},
		{"POST", "/api/models/sync", "model_endpoint_removed"},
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

// Specs naming a removed feature are refused by name, not silently ignored.
func TestRemovedSpecFieldsAreRefusedByName(t *testing.T) {
	q, _ := fixture(t)
	delivery := spec("experiment")
	delivery.OutputDelivery = "async_nas"
	model := spec("experiment")
	model.Needs.Model = "chat"
	for code, s := range map[string]Spec{"output_delivery_removed": delivery, "model_endpoint_removed": model} {
		if _, err := q.Submit(s); httpCode(err) != code {
			t.Errorf("submit = %v, want %s", err, code)
		}
	}
}

// A previous-release worker still reports its catalog engines during a
// rolling upgrade. Strict check-in decoding must accept and drop them.
func TestPreviousReleaseCheckinModelReportsDecode(t *testing.T) {
	body := []byte(`{"model_reports":[{"name":"chat","attempt":"a","state":"ready"}],
		"machine":{"id":"w","session":"s","gpu":"fake","free_memory_gb":1,"last_seen":"2026-12-01T00:00:00Z","machines":null,
		"model_url":"http://127.0.0.1:1","model_config_hash":"h","models":["chat"],"cached_models":["chat"],
		"cache_free_bytes":1,"cache_error":"","copy_reports":[],"copy_bytes_per_second":0,"model_copy_seconds":{},
		"devices":[{"id":"0","platform":"fake","identity":"i","fingerprint":"f","selector":"0","memory_mode":"budget","total_memory_gb":1,"models":[{"model":"chat"}]}]}}`)
	body = bytes.Replace(body, []byte(`"machines":null,`), nil, 1)
	var c Checkin
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		t.Fatal("previous-release check-in refused:", err)
	}
	q, _ := fixture(t)
	c.Machine = machine("w", "fake")
	c.Machine.RetiredModelURL = json.RawMessage(`"http://127.0.0.1:1"`)
	if _, err := q.Checkin(c); err != nil {
		t.Fatal(err)
	}
	if m := q.s.Machines["w"]; m == nil || m.RetiredModelURL != nil {
		t.Fatal("retired model report was retained", m)
	}
}

// A client configured with a retired project credential file is refused by
// every resolver rather than silently falling back to fleet authority. A
// token's shape alone is never refused.
func TestClientRefusesConfiguredProjectCredential(t *testing.T) {
	project := "myce_project_" + strings.Repeat("A", 43)
	authority := ClientAuthority{}
	if c, err := authority.Client("http://127.0.0.1:1", project); err != nil || c.Token != project {
		t.Fatalf("fleet token shaped like a project token refused: %v", err)
	}
	t.Setenv("MYCE_PROJECT_TOKEN_FILE", "/fixture/project-token")
	for name, resolve := range map[string]func() error{
		"client":     func() error { _, err := authority.Client("http://127.0.0.1:1", "fleet"); return err },
		"owner":      func() error { _, err := authority.OwnerClient("http://127.0.0.1:1", "fleet"); return err },
		"foreground": func() error { _, err := ForegroundWorkerClient("http://127.0.0.1:1", "fleet", "", true); return err },
	} {
		var refusal *HTTPError
		if err := resolve(); !errors.As(err, &refusal) || refusal.Code != "scoped_credential_removed" || !strings.Contains(refusal.Message, "MYCE_PROJECT_TOKEN_FILE") {
			t.Errorf("%s resolver with a configured project file = %v, want scoped_credential_removed", name, err)
		}
	}
}
