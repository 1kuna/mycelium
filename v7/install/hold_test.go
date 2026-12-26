package install

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func TestWorkerReportsFailedStandbyDecision(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusInternalServerError} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
			}))
			defer srv.Close()
			c, err := client.New(client.Config{Queue: srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			l, err := localLayout(t.TempDir(), "queue")
			if err != nil {
				t.Fatal(err)
			}
			err = l.holdQueue(t.Context(), contract.NodeConfig{Host: "example"}, c)
			if status == http.StatusNotFound {
				if err != nil {
					t.Fatalf("queue without standby support: %v", err)
				}
				return
			}
			var api *contract.APIError
			if !errors.As(err, &api) || api.Status != status {
				t.Fatalf("standby decision returned %v, want HTTP %d", err, status)
			}
		})
	}
}

// The queue has a computer hold its copy and later give it up. The worker
// there does both, and never touches a queue that began on that computer.
func TestAWorkerBeginsAndEndsItsCopyOfTheQueue(t *testing.T) {
	noService(t)
	identity := IdentityPath(t.TempDir())
	if _, err := newIdentity(identity); err != nil {
		t.Fatal(err)
	}
	pem, err := os.ReadFile(identity)
	if err != nil {
		t.Fatal(err)
	}
	var answer contract.SeatAnswer
	var asked contract.SeatAsk
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&asked)
		json.NewEncoder(w).Encode(answer)
	}))
	defer srv.Close()
	c, err := client.New(client.Config{Queue: srv.URL, Token: "t"})
	if err != nil {
		t.Fatal(err)
	}
	l, err := localLayout(t.TempDir(), "queue")
	if err != nil {
		t.Fatal(err)
	}
	ask := func(a contract.SeatAnswer) contract.NodeConfig {
		t.Helper()
		answer = a
		if err := l.holdQueue(t.Context(), contract.NodeConfig{Host: "m-1"}, c); err != nil {
			t.Fatal(err)
		}
		n, err := readPrevious(l.Config())
		if err != nil {
			t.Fatal(err)
		}
		return n.NodeConfig
	}
	if n := ask(contract.SeatAnswer{}); n.Member || asked.Holds || asked.Machine != "m-1" {
		t.Fatalf("unasked, it holds %+v after asking %+v", n, asked)
	}
	n := ask(contract.SeatAnswer{Begin: &contract.SeatPackage{Identity: pem, Token: fleetToken, Listen: "10.0.0.1:7331", Joining: ":7332"}})
	if !n.Member || !n.Standbys || n.Host != "m-1" || n.Listen != "127.0.0.1:7331" || n.JoiningListen != ":7332" {
		t.Fatalf("its queue: %+v", n)
	}
	if token, _, err := client.Authority(n); err != nil || token != fleetToken {
		t.Errorf("its programs can't use the queue: %v", err)
	}
	if got, err := os.ReadFile(IdentityPath(filepath.Dir(n.DB))); err != nil || string(got) != string(pem) {
		t.Errorf("other computers would not know it as the queue: %v", err)
	}
	if n := ask(contract.SeatAnswer{}); !n.Member || !asked.Holds {
		t.Error("it doesn't keep its copy, or doesn't say that it has one")
	}
	if n := ask(contract.SeatAnswer{End: true}); n.Member {
		t.Error("it keeps a copy the queue no longer wants")
	}
	if _, err := os.Stat(filepath.Dir(n.DB)); !os.IsNotExist(err) {
		t.Errorf("the copy's files stay: %v", err)
	}

	// A queue that began here is never replaced or removed.
	began := contract.NodeConfig{Queue: "http://127.0.0.1:7331", Host: "m-1", DB: n.DB}
	if err := writeJSON(l.Config(), began); err != nil {
		t.Fatal(err)
	}
	if n := ask(contract.SeatAnswer{End: true}); n.DB != began.DB || n.Member {
		t.Errorf("the queue here became %+v", n)
	}
}
