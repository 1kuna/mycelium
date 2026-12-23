package install

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// The hub comes back on another address. Its computers find it by its key,
// pass over another queue that also announces itself, and remember it.
func TestFollowQueueToItsNewAddress(t *testing.T) {
	_, srv, pin := attachServer(t)
	srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("{}")) })
	cert, _, err := testIdentity(IdentityPath(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	other := httptest.NewUnstartedServer(nil)
	other.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	other.StartTLS()
	t.Cleanup(other.Close)
	old := discover
	discover = func(context.Context) (<-chan string, error) {
		out := make(chan string, 2)
		out <- other.URL
		out <- srv.URL
		close(out)
		return out, nil
	}
	t.Cleanup(func() { discover = old })
	root := t.TempDir()
	config, gone := filepath.Join(root, "config.json"), "https://127.0.0.1:1"
	n := contract.NodeConfig{Host: "m-1", Queue: gone, JoiningFile: filepath.Join(root, "joining.json")}
	if err := writeJSON(config, n); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(n.JoiningFile, client.Joining{Version: 1, Fingerprint: pin, Token: "own", Address: gone}); err != nil {
		t.Fatal(err)
	}
	command, err := client.FromInstalled(config) // begun before the move was noticed
	if err != nil {
		t.Fatal(err)
	}
	hc := &http.Client{Transport: FollowQueue(config, gone, pin)}
	eventually := func(what string, ok func() bool) {
		for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal(what)
			}
		}
	}
	eventually("never reached the queue at its new address", func() bool {
		r, err := hc.Get(gone + "/api/ping")
		if err == nil {
			r.Body.Close()
		}
		return err == nil
	})
	eventually("the new address was not saved", func() bool {
		cfg, err := client.ReadInstalled(config)
		j, jerr := client.ReadJoining(n.JoiningFile)
		return err == nil && jerr == nil && cfg.Queue == srv.URL && j.Address == srv.URL && j.Token == "own" && cfg.Host == "m-1"
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := command.Call(ctx, http.MethodGet, "/api/ping", nil, nil); err != nil {
		t.Fatalf("a command begun before the move: %v", err)
	}
}

// A hub that only restarted is not followed to another of its addresses.
func TestFollowQueueKeepsAnAddressThatAnswersAgain(t *testing.T) {
	_, srv, pin := attachServer(t)
	at := srv.Listener.Addr().String()
	srv.Config.Handler = http.NotFoundHandler()
	old := discover
	checked := make(chan struct{})
	discover = func(context.Context) (<-chan string, error) {
		out := make(chan string, 1)
		out <- "https://localhost:" + strings.Split(at, ":")[1] // the same queue by another name
		close(out)
		close(checked)
		return out, nil
	}
	t.Cleanup(func() { discover = old })
	var down atomic.Bool
	down.Store(true)
	f := &follower{home: at, at: at, moved: func(to string) { t.Errorf("moved to %s", to) }}
	f.probe = func(ctx context.Context, origin string) bool {
		return !(origin == "https://"+at && down.Swap(false)) && isQueueAt(ctx, origin, pin)
	}
	f.look(at)
	<-checked
	for looking := true; looking; time.Sleep(5 * time.Millisecond) {
		f.mu.Lock()
		looking = f.looking
		f.mu.Unlock()
	}
}
