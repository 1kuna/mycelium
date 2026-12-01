package myce

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"strings"
	"testing"
)

func signedTestRelease(t *testing.T) ([]byte, ed25519.PublicKey, ReleaseManifest) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	m := ReleaseManifest{Version: "v1.0.1", StartGate: StartGateProtocol, AttemptProtocol: AttemptProtocol}
	for _, target := range [][2]string{{"linux", "amd64"}, {"linux", "arm64"}, {"darwin", "arm64"}} {
		m.Artifacts = append(m.Artifacts, ReleaseArtifact{OS: target[0], Arch: target[1], File: "myce-" + target[0] + "-" + target[1], SHA256: strings.Repeat("a", 64), Size: 123, NativeSensing: target[0] == "darwin"})
	}
	data, _ := json.Marshal(m)
	envelope, _ := json.Marshal(SignedRelease{Manifest: data, Signature: ed25519.Sign(key, data)})
	return envelope, pub, m
}
