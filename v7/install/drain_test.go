package install

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func TestForcedDrainReturnsQueueRefusal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/workers/fixture/leave" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		http.Error(w, "forbidden", http.StatusForbidden)
	}))
	defer srv.Close()
	c, err := client.New(client.Config{Queue: srv.URL, HTTP: srv.Client()})
	if err != nil {
		t.Fatal(err)
	}
	err = drain(t.Context(), c, contract.NodeConfig{Host: "fixture"}, true, io.Discard)
	var api *contract.APIError
	if !errors.As(err, &api) || api.Status != http.StatusForbidden {
		t.Fatalf("forced drain returned %v, want HTTP 403", err)
	}
}
