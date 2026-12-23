package client

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"mycelium/v7/api"
	"mycelium/v7/contract"
)

type noBlobs struct{ contract.Blobs }

func (noBlobs) Handler() http.Handler { return http.NotFoundHandler() }

// The queue a machine moved away from can come back at the same address. Its
// refusal must not read as the new queue's: the worker would let a finished
// job go, and the new queue would run it again.
func TestMovedWorkerTrustsOnlyItsQueue(t *testing.T) {
	stale := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		w.Write([]byte(`{"error":"stale","code":"request_stale"}`))
	})
	for name, h := range map[string]http.Handler{
		"replicated queue":    stale,
		"another plain queue": api.Handler(nil, noBlobs{}, api.Options{Token: "test", Queue: "other"}),
		"its queue":           api.Handler(nil, noBlobs{}, api.Options{Token: "test", Queue: "mine"}),
	} {
		t.Run(name, func(t *testing.T) {
			s := httptest.NewServer(h)
			defer s.Close()
			c, err := New(Config{Queue: s.URL, Token: "wrong", HTTP: &http.Client{Transport: OnlyQueue("mine", http.DefaultTransport)}})
			if err != nil {
				t.Fatal(err)
			}
			err = c.Complete(t.Context(), contract.AttemptResult{})
			var refusal *contract.APIError
			if answered := errors.As(err, &refusal); answered != (name == "its queue") {
				t.Fatalf("%v", err)
			} else if !answered && !strings.Contains(err.Error(), "another queue answered") {
				t.Fatal(err)
			}
		})
	}

	// Without the check on the way in, another plain queue would act first.
	s := httptest.NewServer(api.Handler(nil, noBlobs{}, api.Options{Token: "test", Queue: "other"}))
	defer s.Close()
	req, _ := http.NewRequest("POST", s.URL+"/api/workers/complete", nil)
	req.Header.Set(contract.QueueHeader, "mine")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusMisdirectedRequest {
		t.Fatalf("%v %v", resp, err)
	}
}
