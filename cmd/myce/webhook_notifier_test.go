package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWebhookNotifier(t *testing.T) {
	const secret = "fixture-bearer"
	requests := make(chan profileNotification, 1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" ||
			r.Header.Get("User-Agent") != "Mycelium-Notifier/1.0" || r.URL.Query().Get("token") != secret {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/unexpected", http.StatusTemporaryRedirect)
		case "/wake":
			var event profileNotification
			if json.NewDecoder(r.Body).Decode(&event) != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			requests <- event
			w.WriteHeader(http.StatusAccepted)
		default:
			t.Error("webhook request followed a redirect")
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer server.Close()
	file := filepath.Join(t.TempDir(), "binding")
	binding := webhookNotifierPrefix + file
	writeBinding := func(value string, mode os.FileMode) {
		t.Helper()
		if err := os.WriteFile(file, []byte(value+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(file, mode); err != nil {
			t.Fatal(err)
		}
	}
	writeBinding(server.URL+"/wake?token="+secret, 0600)
	resolved, err := profileNotifier(t.Context(), binding)
	if err != nil || resolved != binding {
		t.Fatalf("private binding did not arm: %v", err)
	}
	want := profileNotification{JobID: "job", DeliveryID: "delivery", Key: "key", Status: "succeeded"}
	payload, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	transport := server.Client().Transport
	if err := deliverWebhookNotification(t.Context(), binding, payload, transport); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-requests:
		if got.JobID != want.JobID || got.DeliveryID != want.DeliveryID || got.Status != want.Status || got.Key != want.Key {
			t.Fatalf("wrong event: %+v", got)
		}
	default:
		t.Fatal("receiver accepted no event")
	}

	writeBinding(server.URL+"/redirect?token="+secret, 0600)
	if err := deliverWebhookNotification(t.Context(), binding, payload, transport); err == nil || err.Error() != "webhook notification rejected (HTTP 307)" {
		t.Fatalf("expected redirect rejection: %v", err)
	}
	server.Close()
	if err := deliverWebhookNotification(t.Context(), binding, payload, transport); err == nil || strings.Contains(err.Error(), secret) {
		t.Fatal("transport error was missing or revealed the URL")
	}
	writeBinding(server.URL+"/wake?token="+secret, 0644)
	if _, err := profileNotifier(t.Context(), binding); err == nil {
		t.Fatal("public binding file passed preflight")
	}
	writeBinding("http://fixture.invalid?token="+secret, 0600)
	if _, err := profileNotifier(t.Context(), binding); err == nil || strings.Contains(err.Error(), secret) {
		t.Fatal("invalid URL error was missing or revealed the URL")
	}
}
