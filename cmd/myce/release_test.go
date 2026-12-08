package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"mycelium/internal/command"
	"mycelium/internal/myce"
)

func TestEnrollmentBootstrapArgv(t *testing.T) {
	binary := devTestBinary(t)
	home := t.TempDir()
	ticket := strings.Repeat("a", 64)
	args := []string{"install", "worker", "--enroll", "--queue", "https://queue.invalid",
		"--pin", strings.Repeat("b", 64), "--ticket-stdin",
		"--release-version", myce.BuildVersion, "--release-sha", strings.Repeat("0", 64)}
	for _, tt := range []struct {
		name  string
		extra []string
		want  string
	}{
		{"bootstrap", nil, "release checksum refused before install"},
		{"argv ticket", []string{"--ticket=" + ticket}, "flag provided but not defined: -ticket"},
		{"preview", []string{"--dry-run"}, "enrollment owns joining authority"},
		{"unverified binary", []string{"--release-sha="}, "release checksum refused before install"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), binary, append(args, tt.extra...)...)
			cmd.Dir = home
			cmd.Env = []string{"HOME=" + home, "PATH=/usr/bin:/bin"}
			cmd.Stdin = strings.NewReader(ticket + "\n")
			data, err := cmd.CombinedOutput()
			if strings.Contains(string(data), ticket) {
				t.Fatal("command exposed the enrollment ticket")
			}
			if err == nil || !strings.Contains(string(data), tt.want) {
				t.Fatalf("enrollment did not refuse safely: %v\n%s", err, data)
			}
			if _, err := os.Stat(filepath.Join(home, ".cache", "mycelium", "bootstrap")); !os.IsNotExist(err) {
				t.Fatal("enrollment modified bootstrap state before validation", err)
			}
		})
	}
}

func TestReleaseApproveUsesInstalledAuthorityWithoutReconfiguration(t *testing.T) {
	t.Setenv("MYCE_TOKEN", "")
	t.Setenv("MYCE_QUEUE", "")
	t.Setenv("MYCE_JOINING_FILE", "")
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	requireNoError(t, err)
	m := myce.ReleaseManifest{Version: "v1.0.2", StartGate: myce.StartGateProtocol, AttemptProtocol: myce.AttemptProtocol}
	for _, target := range myce.ReleaseTargets {
		m.Artifacts = append(m.Artifacts, myce.ReleaseArtifact{OS: target.OS, Arch: target.Arch, File: "myce-" + target.OS + "-" + target.Arch, SHA256: strings.Repeat("a", 64), Size: 123, NativeSensing: target.NativeSensing})
	}
	payload, _ := json.Marshal(m)
	signed, _ := json.Marshal(myce.SignedRelease{Manifest: payload, Signature: ed25519.Sign(private, payload)})
	var requests atomic.Int32
	var ca []byte
	var server *httptest.Server
	origin := "https://publisher.invalid/new"
	server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		// A version alone resolves beside the queue's approved release.
		switch r.Method + " " + r.URL.Path {
		case "GET /api/invites/release":
			json.NewEncoder(w).Encode(myce.EnrollmentRelease{Origin: server.URL + "/releases/v1.0.1", PublisherKey: pub, CACert: string(ca)})
			return
		case "GET /releases/v1.0.2/release.json":
			w.Write(signed)
			return
		}
		if r.Method != "POST" || r.URL.Path != "/api/invites/release" || r.Header.Get("Authorization") != "Bearer fixture-authority" {
			t.Error("approval did not use authenticated admin endpoint")
		}
		var request myce.EnrollmentReleaseApproval
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		verified, err := myce.VerifyRelease(request.SignedRelease, pub)
		if err != nil || verified.Version != m.Version || !bytes.Equal(request.PublicKey, pub) || !request.AllowDowngrade || request.CACert != string(ca) || request.Origin != origin {
			t.Error("signed release, provisioned trust or explicit force not forwarded", err)
		}
		w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	root := t.TempDir()
	joining, config := filepath.Join(root, "joining.json"), filepath.Join(root, "config.json")
	hash := sha256.Sum256(server.Certificate().Raw)
	requireNoError(t, myce.WriteInvitation(joining, myce.Invitation{Version: 1, Fingerprint: hex.EncodeToString(hash[:]), Token: "fixture-authority", Address: server.URL}))
	saved, _ := json.Marshal(myce.ServiceConfig{Role: "queue", JoiningFile: joining, DB: "queue.db", EnvironmentCatalog: "environments.yaml", Listen: "127.0.0.1:7331", CPUQuota: "80%"})
	keyDER, err := x509.MarshalPKIXPublicKey(pub)
	requireNoError(t, err)
	manifestPath, keyPath, caPath := filepath.Join(root, "release.json"), filepath.Join(root, "publisher.pem"), filepath.Join(root, "ca.pem")
	ca = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	for path, data := range map[string][]byte{config: saved, manifestPath: signed, keyPath: pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: keyDER}), caPath: ca} {
		requireNoError(t, os.WriteFile(path, data, 0600))
	}
	args := []string{"approve", "--config", config, "--release-manifest", manifestPath, "--release-key", keyPath, "--release-url", "https://publisher.invalid/new", "--release-ca", caPath, "--allow-downgrade"}
	output := captureJoiningOutput(t, func() error { return releaseCommand(args) })
	if requests.Load() != 1 || !strings.Contains(output, `"approved_version":"v1.0.2"`) || strings.Contains(output, "fixture-authority") {
		t.Fatalf("unexpected approval output: %q (%d requests)", output, requests.Load())
	}
	after, err := os.ReadFile(config)
	if err != nil || !bytes.Equal(saved, after) {
		t.Fatal("approval rewrote service configuration", err)
	}
	verified := captureJoiningOutput(t, func() error {
		return releaseCommand([]string{"approve", "--verify-only", "--config", filepath.Join(root, "absent.json"), "--release-manifest", manifestPath, "--release-key", keyPath, "--release-url", "https://publisher.invalid/new", "--release-ca", caPath})
	})
	if requests.Load() != 1 || !strings.Contains(verified, `"verified_version":"v1.0.2"`) {
		t.Fatalf("verify-only should use only local signed release evidence: %q (%d requests)", verified, requests.Load())
	}
	requireNoError(t, os.WriteFile(manifestPath, payload, 0600))
	if err = releaseCommand(args); err == nil || requests.Load() != 1 {
		t.Fatal("unsigned manifest reached queue despite local verification", err)
	}
	origin = server.URL + "/releases/v1.0.2"
	output = captureJoiningOutput(t, func() error {
		return releaseCommand([]string{"approve", "v1.0.2", "--config", config, "--allow-downgrade"})
	})
	if requests.Load() != 4 || !strings.Contains(output, `"approved_version":"v1.0.2"`) {
		t.Fatalf("version approval: %q (%d requests)", output, requests.Load())
	}
}

func TestReleaseVersionRefusesWrongArtifactProtocolOrTarget(t *testing.T) {
	for _, args := range [][]string{
		{"--expect-version", "wrong-version"},
		{"--expect-os", "wrong-os"},
		{"--expect-arch", "wrong-arch"},
		{"--expect-start-gate", "wrong-protocol"},
		{"--expect-attempt-protocol", "wrong-protocol"},
	} {
		if err := versionCommand(args); err == nil {
			t.Fatal("wrong artifact accepted", args)
		}
	}
	captureJoiningOutput(t, func() error {
		return versionCommand([]string{"--expect-version", myce.BuildVersion, "--expect-os", runtime.GOOS, "--expect-arch", runtime.GOARCH, "--expect-start-gate", myce.StartGateProtocol, "--expect-attempt-protocol", myce.AttemptProtocol, "--require-native-sensing"})
	})
}

func versionCommand(args []string) error {
	err := command.Run(append([]string{"version"}, args...))
	return err
}

func releaseCommand(args []string) error {
	err := command.Run(append([]string{"release"}, args...))
	return err
}
