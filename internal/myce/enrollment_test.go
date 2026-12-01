package myce

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestEnrollmentRunnerSmokeStripsTokenAndRetainsNoCustody(t *testing.T) {
	t.Setenv("MYCE_TOKEN", "private-smoke-test-token")
	dir := t.TempDir()
	if err := enrollmentRunnerSmoke(context.Background(), dir, RealClock{}); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "enrollment-command-*.json"))
	if err != nil || len(files) != 0 {
		t.Fatal("smoke custody retained", files, err)
	}
}

// A crash after the queue drained the host, but before the worker recorded
// that drain, leaves only the saved intent. The next run proves ownership with
// the queue, resumes exactly that drain and retires the receipt. A drain the
// worker can't prove it owns stays in place.
func TestEnrollmentDrainRecoversAfterCrash(t *testing.T) {
	q, _ := fixture(t)
	server := httptest.NewServer(API{Queue: q, Token: "secret"}.Handler())
	defer server.Close()
	ctx := context.Background()
	client := Client{URL: server.URL, Token: "secret"}
	c := ServiceConfig{State: t.TempDir(), HostID: "host-a", Name: "worker-a"}
	path := "/api/hosts/host-a/maintenance"
	drain := func(owner string) HostMaintenanceStatus {
		var before, after HostMaintenanceStatus
		if err := client.Call(ctx, "GET", path, nil, &before); err != nil {
			t.Fatal(err)
		}
		mode := before.Policy.Mode
		if before.Policy.UpdatedAt.IsZero() {
			mode = ""
		}
		if err := saveWorkerJSON(c.State, enrollmentResumeFile, enrollmentResumeReceipt{Intent: true, Host: c.HostID, Name: c.Name, UpdatedAt: before.Policy.UpdatedAt, DrainOwner: owner}); err != nil {
			t.Fatal(err)
		}
		if err := client.Call(ctx, "POST", path, HostMaintenanceRequest{Action: "drain", IfMode: mode, IfUpdatedAt: &before.Policy.UpdatedAt, DrainOwner: owner}, &after); err != nil {
			t.Fatal(err)
		}
		return after
	}
	mode := func() string {
		var s HostMaintenanceStatus
		if err := client.Call(ctx, "GET", path, nil, &s); err != nil {
			t.Fatal(err)
		}
		return s.Policy.Mode
	}

	drained := drain("enrollment-owner")
	recovered, err := ResolveEnrollmentUpgrade(ctx, c, client)
	if err != nil || recovered.Policy.DrainOwner != "enrollment-owner" || !recovered.Policy.UpdatedAt.Equal(drained.Policy.UpdatedAt) {
		t.Fatalf("crashed drain not recovered: %+v %v", recovered.Policy, err)
	}
	if saved, err := ReadEnrollmentUpgrade(c); err != nil || saved.Policy.Mode != "drained" {
		t.Fatalf("recovered drain not persisted: %+v %v", saved.Policy, err)
	}
	if err := FinishEnrollmentUpgrade(ctx, c, client, recovered); err != nil {
		t.Fatal(err)
	}
	if got := mode(); got != "enabled" {
		t.Fatalf("owned drain not resumed: %s", got)
	}
	if _, err := os.Stat(filepath.Join(c.State, enrollmentResumeFile)); !os.IsNotExist(err) {
		t.Fatal("resume receipt not retired", err)
	}

	drain("operator")
	if err := saveWorkerJSON(c.State, enrollmentResumeFile, enrollmentResumeReceipt{Intent: true, Host: c.HostID, Name: c.Name, DrainOwner: "enrollment-owner"}); err != nil {
		t.Fatal(err)
	}
	if _, err := ResolveEnrollmentUpgrade(ctx, c, client); err == nil {
		t.Fatal("resumed a drain it does not own")
	}
	if got := mode(); got != "drained" {
		t.Fatalf("foreign drain changed: %s", got)
	}
}

// Without a signed release, myce invite still prints one line. It carries a
// one-time ticket, never the fleet token, and redeeming the ticket yields the
// enrolled worker's authority.
func TestInviteLineWithoutRelease(t *testing.T) {
	q, _ := fixture(t)
	identity, err := LoadJoiningIdentity(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cert, err := identity.TLS()
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(API{Queue: q, Token: "fleet-secret"}.HandlerWithJoiningIdentity(identity.Fingerprint()))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	server.StartTLS()
	defer server.Close()
	authority := Invitation{Version: 1, Fingerprint: identity.Fingerprint(), Token: "fleet-secret", Address: server.URL}
	home := t.TempDir()
	dir := filepath.Join(home, ".local", "share", "mycelium", "worker")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	joining := filepath.Join(dir, "joining.json")
	if err := WriteInvitation(joining, authority); err != nil {
		t.Fatal(err)
	}
	config, _ := json.Marshal(ServiceConfig{Role: "worker", JoiningFile: joining})
	if err := os.WriteFile(filepath.Join(dir, "config.json"), config, 0600); err != nil {
		t.Fatal(err)
	}
	line, err := IssueInvite(t.Context(), home, 15*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	fields := strings.Fields(line)
	if strings.Contains(line, "fleet-secret") || len(fields) != 13 || fields[0] != "printf" || !strings.Contains(line, "| myce install worker --enroll --queue ") {
		t.Fatalf("unexpected join line: %q", line)
	}
	redeemed, err := RedeemInvitation(t.Context(), server.URL, identity.Fingerprint(), fields[2])
	if err != nil || redeemed.Token != "fleet-secret" {
		t.Fatal("join line ticket did not redeem the fleet authority", err)
	}
	if _, err := RedeemInvitation(t.Context(), server.URL, identity.Fingerprint(), fields[2]); err == nil {
		t.Fatal("ticket redeemed twice")
	}
}
