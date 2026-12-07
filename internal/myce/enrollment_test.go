package myce

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestEnrollmentRunnerSmokeStripsTokenAndRetainsNoCustody(t *testing.T) {
	t.Run("runner-smoke", func(t *testing.T) {
		t.Setenv("MYCE_TOKEN", "private-smoke-test-token")
		dir := t.TempDir()
		if err := enrollmentRunnerSmoke(context.Background(), dir, RealClock{}); err != nil {
			t.Fatal(err)
		}
		files, err := filepath.Glob(filepath.Join(dir, "enrollment-command-*.json"))
		if err != nil || len(files) != 0 {
			t.Fatal("smoke custody retained", files, err)
		}
	})
	t.Run("prerequisite-probe", func(t *testing.T) {
		t.Setenv("MYCE_TOKEN", "synthetic-test-secret")
		dir := t.TempDir()
		// Exercise the real prerequisite runner with an owned fake uv command.
		// Hardware probe commands remain guarded in tests.
		path := filepath.Join(dir, "uv")
		if err := os.WriteFile(path, []byte("#!/bin/sh\nif [ \"${MYCE_TOKEN+x}\" = x ]; then exit 9; fi\nprintf 'uv 0.8.22\\n'\n"), 0700); err != nil {
			t.Fatal(err)
		}
		p := LocalMachineProbe()
		for _, override := range []bool{false, true} {
			var err error
			if override {
				_, err = p.CommandEnv(context.Background(), map[string]string{"MYCE_TOKEN": "must-not-pass"}, path)
			} else {
				_, err = p.Command(context.Background(), path, "--version")
			}
			if err != nil {
				t.Errorf("probe inherited token (override=%v): %v", override, err)
			}
		}
	})
}

// myce invite hands a ticket only to a verified signed release: without one it
// refuses, it refuses to print a loopback origin the new machine can't dial,
// and the signed line carries the reachable origin and a redeemable ticket but
// never the fleet token.
func TestInviteLineRequiresSignedReleaseAndReachableOrigin(t *testing.T) {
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
	reachable := "https://queue.invalid:7443"
	if _, err := IssueInvite(t.Context(), home, "", 15*time.Minute); err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatal("printed a loopback origin", err)
	}
	if _, err := IssueInvite(t.Context(), home, reachable, 15*time.Minute); err == nil || !strings.Contains(err.Error(), "release_unavailable") {
		t.Fatal("invited without a signed release", err)
	}

	_, _, manifest := signedTestRelease(t)
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	payload, _ := json.Marshal(manifest)
	signed, _ := json.Marshal(SignedRelease{Manifest: payload, Signature: ed25519.Sign(private, payload)})
	if err := q.ConfigureEnrollmentRelease(signed, pub, "https://publisher.invalid/release"); err != nil {
		t.Fatal(err)
	}
	line, err := IssueInvite(t.Context(), home, reachable, 15*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	fields := strings.Fields(line)
	script, err := base64.StdEncoding.DecodeString(strings.Trim(fields[2], "'"))
	if err != nil || strings.Contains(line, "fleet-secret") || strings.Contains(string(script), "fleet-secret") {
		t.Fatalf("unexpected join line: %q %v", line, err)
	}
	text := string(script)
	if !strings.Contains(text, "verify \"$part\" ||") || !strings.Contains(text, "--queue '"+reachable+"'") || !strings.Contains(text, `--release-sha "$hash"`) {
		t.Fatalf("join line does not verify the binary before enrolling at the reachable origin:\n%s", text)
	}
	_, body, _ := strings.Cut(text, "<<'MYCE_ENROLLMENT_TICKET'\n")
	ticket, _, _ := strings.Cut(body, "\n")
	redeemed, err := RedeemInvitation(t.Context(), server.URL, identity.Fingerprint(), ticket)
	if err != nil || redeemed.Token != "fleet-secret" {
		t.Fatal("join line ticket did not redeem the fleet authority", err)
	}
}
