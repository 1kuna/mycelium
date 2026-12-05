package myce

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCurrentProtocolRejectsMissingIdentity(t *testing.T) {
	q, _ := fixture(t)
	for _, path := range []string{"/api/workers/checkin", "/api/workers/launch", "/api/workers/started", "/api/workers/complete", "/api/workers/log", "/api/workers/environment-log", "/api/workers/one/leave", "/api/files/checkpoint", "/api/workers/one/events"} {
		for _, protocol := range []string{"", "durable-start-v1", "host-attempt-v3"} {
			method := "POST"
			if strings.HasSuffix(path, "/events") {
				method = "GET"
			}
			r := httptest.NewRequest(method, path, strings.NewReader(`{}`))
			r.Header.Set("Authorization", "Bearer test")
			r.Header.Set("X-Myce-Start-Gate", protocol)
			w := httptest.NewRecorder()
			API{q, "test"}.Handler().ServeHTTP(w, r)
			if w.Code != http.StatusUpgradeRequired {
				t.Fatalf("%s: %d", path, w.Code)
			}
		}
	}
	for _, edit := range []func(*Checkin){func(c *Checkin) { c.Machine.Session = "" }, func(c *Checkin) { c.Machine.CapabilityProfile = nil }} {
		c := Checkin{Machine: machine("current", "fake")}
		edit(&c)
		if _, err := q.Checkin(c); err == nil {
			t.Fatal("accepted absent identity/profile")
		}
	}
	server := httptest.NewServer(API{q, "test"}.Handler())
	defer server.Close()
	client := Client{URL: server.URL, Token: "test"}
	badCheckin := Checkin{AttemptProtocol: keyedAttemptProtocol, Machine: machine("current", "fake")}
	badCheckin.Machine.CapabilityProfile = nil
	var reply Reply
	err := client.Call(context.Background(), "POST", "/api/workers/checkin", badCheckin, &reply)
	var refusal *HTTPError
	if !errors.As(err, &refusal) || refusal.Status != 426 || refusal.Code != "worker_protocol_invalid" || !strings.Contains(refusal.Message, "capability profile") {
		t.Fatalf("unhelpful protocol refusal: %v", err)
	}
	for _, gpu := range []string{"cuda", "xpu", "metal", "fake"} {
		for _, layout := range []string{"separate", "unified"} {
			m := machine("current-"+gpu+layout, gpu)
			m.CapabilityProfile.MemoryLayout = layout
			if _, err := q.Checkin(Checkin{Machine: m}); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Protocol validation is independent of which equal-value peer pulls first.
	wanted := spec("experiment")
	wanted.AllowedMachines = []string{"worker"}
	s := submit(t, q, wanted)
	a := check(t, q, machine("worker", "fake"), nil).Job
	if a == nil || a.ID != s.ID {
		t.Fatal("assignment")
	}
	before := storedTestJob(t, q, a.ID)
	bad := result(a, true)
	bad.Session = ""
	if err := q.Complete(bad); err == nil {
		t.Fatal("empty session discharged custody")
	}
	if storedTestJob(t, q, a.ID).ReleaseConfirmed != before.ReleaseConfirmed {
		t.Fatal("custody changed")
	}
}

// #2724: a scalar check-in has room for one offer.
func TestCurrentProtocolScalarWorkerReceivesOneOffer(t *testing.T) {
	q, clock := fixture(t)
	m := cpuMachine("legacy", "legacy", "cpu", 8, 64)
	machineCheck(t, q, m)
	first := submit(t, q, cpuSpec(1, 1))
	clock.Advance(time.Second)
	second := submit(t, q, cpuSpec(1, 1))
	r := machineCheck(t, q, m)
	offers := 0
	for _, a := range r.Attempts {
		if a.Job != nil {
			offers++
		}
	}
	if offers != 1 || assignedJob(r) == nil || assignedJob(r).ID != first.ID || job(t, q, second.ID).State != "queued" {
		t.Fatalf("scalar check-in got %d offers, second state=%s", offers, job(t, q, second.ID).State)
	}
}

func TestCurrentProtocolCredentials(t *testing.T) {
	path := filepath.Join(t.TempDir(), "service-secret")
	if err := os.WriteFile(path, []byte(`{"token":"synthetic-secret"}`), 0600); err != nil {
		t.Fatal(err)
	}
	c := ServiceConfig{Credentials: path}
	if _, err := ReadServiceToken(c); err == nil {
		t.Fatal("old JSON credential store was used at runtime")
	}
	if err := os.WriteFile(path, []byte("MYCE_TOKEN=synthetic-secret\nMYCE_QUEUE=http://127.0.0.1:1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if token, err := ReadServiceToken(c); err != nil || token != "synthetic-secret" {
		t.Fatal("literal credential mechanism refused")
	}
}
