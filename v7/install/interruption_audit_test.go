package install

import (
	"bytes"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestAuditQueueUpgradeAfterApprovalBeforeBinaryRename(t *testing.T) {
	pub, keyFile := publisherKeys(t)
	binary := fakeRelease("v7.1.0")
	m := manifest("v7.1.0")
	for i := range m.Artifacts {
		m.Artifacts[i].SHA256, m.Artifacts[i].Size = digest(binary), int64(len(binary))
	}
	signed, err := Sign(m, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write(binary) }))
	defer srv.Close()
	ca := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))
	exe := filepath.Join(t.TempDir(), "myce")
	if err := os.WriteFile(exe, fakeRelease("v7.0.0"), 0755); err != nil {
		t.Fatal(err)
	}
	q := &settings{m: map[string][]byte{}}
	// The approval row committed before the process could publish .next.
	if err := storeRelease(t.Context(), q, Release{Signed: signed, Key: pub, Manifest: m, Origin: srv.URL, CACert: ca}); err != nil {
		t.Fatal(err)
	}
	self := &Self{Running: "v7.0.0", Exe: exe}
	if restart, err := self.Converge(t.Context(), q); err != nil || !restart {
		t.Fatalf("old binary after interruption: restart %v, %v", restart, err)
	}
	if got, err := os.ReadFile(exe); err != nil || !bytes.Equal(got, binary) {
		t.Fatalf("replacement not published: %q, %v", got, err)
	}
	targets := func() map[string]contract.ReleaseTarget {
		t.Helper()
		raw, err := q.Setting(t.Context(), contract.SettingRelease)
		if err != nil {
			t.Fatal(err)
		}
		var release contract.FleetRelease
		if err := json.Unmarshal(raw, &release); err != nil {
			t.Fatal(err)
		}
		return release.Targets
	}
	if len(targets()) != 0 {
		t.Fatal("targets enabled before the queue ran the new binary")
	}
	self = &Self{Running: "v7.1.0", Exe: exe}
	if restart, err := self.Converge(t.Context(), q); err != nil || restart {
		t.Fatalf("new binary after second interruption: restart %v, %v", restart, err)
	}
	if got := targets()[runtimeTarget()]; got.Version != m.Version || got.SHA256 != digest(binary) {
		t.Fatal("queue running the approved binary did not enable targets")
	}
}

func TestAuditAttachExpiresBeforeNextStep(t *testing.T) {
	d := &attachDesk{open: map[string]*waiting{
		"fixture": {seen: time.Now().Add(-knockLife - time.Second), done: make(chan error, 1)},
	}}
	pending := httptest.NewRecorder()
	d.pending(pending, httptest.NewRequest(http.MethodGet, routeAttachPending, nil))
	if pending.Code != http.StatusOK || len(d.open) != 0 {
		t.Fatalf("expired attach still pending: %d %q", pending.Code, pending.Body)
	}
	pair := httptest.NewRecorder()
	d.exchange(pair, httptest.NewRequest(http.MethodPost, "https://queue.example"+RouteAttachPair, bytes.NewBufferString(`{"session":"fixture"}`)))
	if pair.Code != http.StatusGone || !bytes.Contains(pair.Body.Bytes(), []byte("attach_ended")) {
		t.Fatalf("expired attach continuation = %d %q", pair.Code, pair.Body)
	}
}
