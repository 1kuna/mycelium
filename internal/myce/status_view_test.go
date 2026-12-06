package myce

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func statusViewResponse(t *testing.T, q *Queue, path string) string {
	t.Helper()
	r := httptest.NewRequest("GET", path, nil)
	if strings.HasPrefix(path, "/api/jobs/") {
		r.Header.Set("Authorization", "Bearer status-test")
	} else {
		r.SetBasicAuth("myce", "status-test")
	}
	w := httptest.NewRecorder()
	API{Queue: q, Token: "status-test"}.Handler().ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatalf("%s: status HTTP %d: %s", path, w.Code, w.Body.String())
	}
	return w.Body.String()
}

func TestStatusViewReadOnlyAndTokenProtected(t *testing.T) {
	q, c := fixture(t)
	e := fakeExtension(t)
	if err := q.AddExtension(e); err != nil {
		t.Fatal(err)
	}
	m := placementMachine("test-hypha", "unified", 16, 16, e)
	m.ExtensionReports = []ExtensionReport{{Name: e.Name, Version: e.Version, Digest: e.Digest, Work: "kind:sample", Platform: "fake", Reason: "synthetic-private-secret /private/example"}}
	m.LastSeen = c.Now()
	if err := setMaintenance(t, q, hostID(&m), "disable"); err != nil {
		t.Fatal(err)
	}
	m.CapabilityProfile.Availability = &Availability{Reason: "synthetic-private-secret", CheckedAt: c.Now()}
	if err := q.update(func() error { q.touchMachine(m.ID); q.s.Machines[m.ID] = &m; return nil }); err != nil {
		t.Fatal(err)
	}
	s := Spec{Name: "kind job", Project: "test", Priority: "experiment", Kind: "sample"}
	kind := submit(t, q, s)
	if err := q.update(func() error { q.touchJob(kind.ID).RequeuedByOperator = true; return nil }); err != nil {
		t.Fatal(err)
	}
	s = spec("experiment")
	s.Run.Command = []string{"echo", "synthetic-private-secret"}
	s.Run.Env = map[string]string{"PASSWORD": "synthetic-private-secret"}
	s.Run.Workdir = "/private/example"
	j := submit(t, q, s)
	if err := q.update(func() error {
		job := q.touchJob(j.ID)
		job.Spec.Environment = Environment{LockFile: "/private/example", Python: "3.11"}
		job.Reason = "environment not ready: " + job.Spec.Environment.Key()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The waiting job's reason is the plan's, never its stale stored text.
	for _, path := range []string{"/api/status", "/api/status?view=snapshot"} {
		body := statusViewResponse(t, q, path)
		if strings.Contains(body, "/private/example") || strings.Contains(body, "not ready") {
			t.Errorf("%s must word the plan's wait without the stored text or its private key: %s", path, body)
		}
	}
	for _, path := range []string{"/?sections=jobs,machines", "/api/status?sections=jobs,machines"} {
		body := statusViewResponse(t, q, path)
		for _, bad := range []string{"synthetic-private-secret", "/private/example", "extension.yaml", "baseline/input"} {
			if strings.Contains(body, bad) {
				t.Errorf("%s exposed %s", path, bad)
			}
		}
		if !strings.Contains(body, "planned host maintenance") {
			t.Errorf("%s missing the maintenance explanation: %s", path, body)
		}
	}
	var snap Snapshot
	if err := json.Unmarshal([]byte(statusViewResponse(t, q, "/api/status?sections=jobs,machines")), &snap); err != nil {
		t.Fatal(err)
	}
	if snap.Machines[0].Disabled == "" || snap.Machines[0].ExtensionReports[0].Qualified {
		t.Fatal("redaction lost state")
	}
	// Stored commands and extension contents remain intact for execution.
	for _, j := range q.s.Jobs {
		if j.Spec.Kind == "" && j.Spec.Run.Env["PASSWORD"] != "synthetic-private-secret" {
			t.Fatal("status mutated job")
		}
	}

	h := API{Queue: q, Token: "status-test"}.Handler()
	for _, method := range []string{"GET", "POST", "PUT", "DELETE"} {
		for _, path := range []string{"/", "/api/status"} {
			for _, auth := range []bool{false, true} {
				r := httptest.NewRequest(method, path, nil)
				if auth {
					r.SetBasicAuth("myce", "status-test")
				}
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				want := 401
				if auth && method == "GET" {
					want = 200
				}
				// Basic auth is intentionally accepted for status reads only.
				if w.Code != want {
					t.Fatalf("%s %s auth=%t: %d", method, path, auth, w.Code)
				}
			}
			if method != "GET" {
				r := httptest.NewRequest(method, path, nil)
				r.Header.Set("Authorization", "Bearer status-test")
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if w.Code != 405 {
					t.Fatalf("%s %s: %d", method, path, w.Code)
				}
			}
		}
	}
}
