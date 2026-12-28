package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestHealthNotificationDestinationsUseOneJSONContract(t *testing.T) {
	n := contract.HealthNotification{DeliveryID: "d", OutageID: "o", Kind: "test", Machines: []contract.HealthMachine{{ID: "m", Name: "Machine"}}, Title: "title", Text: "text", Since: time.Unix(1, 0)}
	var got contract.HealthNotification
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	d := destination{Address: srv.URL}
	if reason, paused := d.send(context.Background(), n); reason != "" || paused {
		t.Fatalf("url %q %v", reason, paused)
	}
	if got.DeliveryID != "d" || got.Kind != "test" {
		t.Fatalf("got %+v", got)
	}
	script := filepath.Join(t.TempDir(), "receiver")
	out := script + ".json"
	if err := os.WriteFile(script, []byte("#!/bin/sh\ncat > \"$1\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	d = destination{Address: script + " " + out}
	// command destinations are executable paths, so use a tiny executable that
	// writes stdin to a path supplied by its environment.
	if err := os.WriteFile(script, []byte("#!/bin/sh\ncat > \"$HEALTH_TEST_OUT\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HEALTH_TEST_OUT", out)
	d = destination{Address: script}
	if reason, paused := d.send(context.Background(), n); reason != "" || paused {
		t.Fatalf("command %q %v", reason, paused)
	}
	var command contract.HealthNotification
	b, _ := os.ReadFile(out)
	if err := json.Unmarshal(b, &command); err != nil {
		t.Fatal(err)
	}
	if command.OutageID != "o" {
		t.Fatalf("got %+v", command)
	}
}
