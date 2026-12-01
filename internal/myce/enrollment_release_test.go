package myce

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestEnrollmentReleaseSignedUpdatePreservesCatalogs(t *testing.T) {
	db, root := filepath.Join(t.TempDir(), "queue.db"), t.TempDir()
	clock := &fakeClock{now: time.Unix(1000, 0)}
	q, err := Open(db, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	environments := EnvironmentCatalog{Environments: map[string]map[string]EnvironmentRecipe{
		"tools": {"fake": binaryRecipe(t, "fake")},
	}}
	models := ModelConfig{Idle: time.Minute, Wait: time.Minute, Models: []Model{{
		Name: "example", Engine: "fake", Path: "example.bin", MemoryGB: 1,
		Platforms: []string{"fake"}, Environment: "tools",
	}}}
	if err = q.ConfigureEnvironments(environments); err != nil {
		t.Fatal(err)
	}
	if err = q.ConfigureModels(models); err != nil {
		t.Fatal(err)
	}
	_, _, old := signedTestRelease(t)
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	oldPayload, _ := json.Marshal(old)
	data, _ := json.Marshal(SignedRelease{Manifest: oldPayload, Signature: ed25519.Sign(private, oldPayload)})
	if err = q.ConfigureEnrollmentRelease(data, pub, "https://publisher.invalid/old"); err != nil {
		t.Fatal(err)
	}
	// Simulate installing the next signed runtime, then approving its release
	// through the running queue rather than rebuilding the queue command/config.
	oldBuild := BuildVersion
	BuildVersion = "v1.0.2"
	t.Cleanup(func() { BuildVersion = oldBuild })
	next := old
	next.Version = Version().Version
	payload, _ := json.Marshal(next)
	signed, _ := json.Marshal(SignedRelease{Manifest: payload, Signature: ed25519.Sign(private, payload)})
	request := map[string]any{"signed_release": signed, "public_key": pub, "origin": "https://publisher.invalid/new"}
	server := httptest.NewServer((API{Queue: q, Token: "fixture-authority"}).Handler())
	client := Client{URL: server.URL, Token: "fixture-authority"}
	t.Cleanup(server.Close)
	if err = client.Call(context.Background(), "POST", "/api/invites/release", request, nil); err != nil {
		t.Fatal("signed update could not advance default approval:", err)
	}
	var current EnrollmentRelease
	if err = client.Call(context.Background(), "GET", "/api/invites/release", nil, &current); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(current.Manifest, next) || current.Origin != request["origin"] {
		t.Errorf("default invite still uses old release: %+v", current)
	}
	configuredModels := q.models
	configuredModels.registration = nil // Compare the declaration, excluding its derived index.
	if !reflect.DeepEqual(q.environments, environments) || !reflect.DeepEqual(configuredModels, models) ||
		modelConfigHash(q.models) != modelConfigHash(models) {
		t.Error("approval changed environment/model catalogs")
	}
	// Project NAS identity without changing this persisted signed approval.
	{
		mountRoot := filepath.Dir(q.root)
		if err := q.ConfigureOnboardingNAS(context.Background(), "linux", func(context.Context, string, ...string) ([]byte, error) {
			return []byte("//private:secret@storage.invalid/share " + mountRoot + " cifs rw 0 0\n"), nil
		}); err != nil {
			t.Fatal(err)
		}
		before, _ := json.Marshal(q.s.EnrollmentRelease)
		var current struct {
			NASIdentity NASIdentity `json:"nas_identity"`
		}
		if err := client.Call(context.Background(), "GET", "/api/invites/release", nil, &current); err != nil {
			t.Fatal(err)
		}
		if current.NASIdentity.Fingerprint != nasSourceFingerprint("//storage.invalid/share", "smbfs") || current.NASIdentity.CheckpointPath != filepath.Base(q.root) {
			t.Fatalf("current share metadata missing: %+v", current.NASIdentity)
		}
		after, _ := json.Marshal(q.s.EnrollmentRelease)
		if !bytes.Equal(before, after) {
			t.Fatal("metadata projection changed persisted release")
		}
		public, _ := json.Marshal(current)
		for _, private := range []string{mountRoot, "private", "secret", "storage.invalid"} {
			if strings.Contains(string(public), private) {
				t.Fatal("NAS metadata exposed private mount details")
			}
		}
		client.Token = "wrong-authority"
		if err := client.Call(context.Background(), "GET", "/api/invites/release", nil, nil); err == nil {
			t.Fatal("NAS metadata served without authentication")
		}
	}
	client.Token = "fixture-authority"
	server.Close()
	if err = q.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := Open(db, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	server = httptest.NewServer((API{Queue: restarted, Token: "fixture-authority"}).Handler())
	defer server.Close()
	client.URL = server.URL
	if err = client.Call(context.Background(), "GET", "/api/invites/release", nil, &current); err != nil || !reflect.DeepEqual(current.Manifest, next) {
		t.Fatal("new default did not survive queue restart:", current, err)
	}
	if err = client.Call(context.Background(), "POST", "/api/invites/release", request, nil); err != nil {
		t.Fatal("identical approval was not idempotent:", err)
	}
}
