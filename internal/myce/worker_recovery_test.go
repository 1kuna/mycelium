package myce

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func recoveryWorker(t *testing.T) Worker {
	t.Helper()
	handler := workerTestHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "start_gate": startGateProtocol})
	}))
	// A real listener prevents synctest's virtual time from advancing.
	client := &http.Client{Transport: fetchTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "worker-test.invalid" {
			return http.DefaultTransport.RoundTrip(r)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w.Result(), nil
	})}
	return Worker{EnvironmentLimit: 1 << 20,
		HostMemorySource: func(context.Context) (float64, error) { return 64, nil },
		MemorySource:     func(context.Context) (float64, error) { return 8, nil },
		Client:           Client{URL: "http://worker-test.invalid", HTTP: client}, Machine: machine("recovery-worker", "fake"), StateDir: newTestStateRoot(t), Interval: time.Millisecond, Clock: RealClock{}}
}
func recoveryJob(t *testing.T, command []string) Job {
	t.Helper()
	s := spec("experiment")
	s.Run.Command = command
	return Job{ID: ID(), Spec: s, Attempt: 1, Checkpoint: filepath.Join(t.TempDir(), "job")}
}
