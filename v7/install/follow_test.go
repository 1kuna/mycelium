package install

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
)

func TestFollowReportsDiscoveryStartupFailure(t *testing.T) {
	old := discover
	discover = func(context.Context) (<-chan string, error) {
		return nil, errors.New("generated discovery failure")
	}
	t.Cleanup(func() { discover = old })
	var logs bytes.Buffer
	writer := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(writer) })
	synctest.Test(t, func(t *testing.T) {
		f := &follower{at: "queue.example", probe: func(context.Context, string) bool { return false }}
		f.look(f.at)
		synctest.Wait()
	})
	if !strings.Contains(logs.String(), "queue discovery could not start") {
		t.Fatal("queue discovery startup failed silently")
	}
}

// diskDir is a temporary folder on a disk that has an ID, which a hub needs to
// tell its own folder from a copy. A job's temporary folder can be a mount
// without one. Its work folder is then on a real disk.
func diskDir(t *testing.T) string {
	t.Helper()
	identified := func(dir string) error {
		root, err := os.OpenRoot(dir)
		if err != nil {
			return err
		}
		defer root.Close()
		_, err = memberfs.DirectoryID(root)
		return err
	}
	dir := t.TempDir()
	if identified(dir) == nil {
		return dir
	}
	dir, err := os.MkdirTemp(os.Getenv("MYCE_WORK_DIR"), ".myce-disk-test-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	if err := identified(dir); err != nil {
		t.Fatalf("this test needs a folder on a disk with an ID; set TMPDIR to one: %v", err)
	}
	return dir
}

// The hub comes back on another address while a copy of its folder also runs,
// as in a rehearsal. Its computers pass over the copy and another queue, find
// the hub, and remember it.
func TestFollowQueueToItsNewAddress(t *testing.T) {
	_, hub, _, pin, identity := hubServer(t, "")
	copied := diskDir(t)
	if out, err := exec.Command("cp", "-Rp", filepath.Dir(identity), copied).CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	rehearsal := filepath.Join(copied, "joining", "identity.json")
	_, copy, _, copyPin, _ := hubServer(t, rehearsal)
	_, other, _, _ := lineServer(t)
	if copyPin != pin || !IsCopy(rehearsal) || IsCopy(identity) {
		t.Fatal("the copy isn't told apart from the hub")
	}
	// A copy made over another hub's files keeps that hub's file, not its key.
	over := IdentityPath(diskDir(t))
	if _, err := newIdentity(over); err != nil {
		t.Fatal(err)
	}
	if err := claim(over); err != nil || !IsOriginal(over) {
		t.Fatalf("a new hub isn't the original: %v", err)
	}
	if out, err := exec.Command("cp", "-p", identity, over).CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if IsOriginal(over) {
		t.Fatal("a copy over another hub's files passes for the original")
	}
	old := discover
	t.Cleanup(func() { discover = old })
	var hubIsBack atomic.Bool
	searched := make(chan struct{}, 100)
	discover = func(context.Context) (<-chan string, error) {
		out := make(chan string, 3)
		out <- other.URL
		out <- copy.URL
		if hubIsBack.Load() {
			out <- hub.URL
		}
		close(out)
		searched <- struct{}{}
		return out, nil
	}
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
	reached := func() bool {
		r, err := hc.Get(gone + "/api/ping")
		if err == nil {
			r.Body.Close()
		}
		return err == nil
	}
	eventually := func(what string, ok func() bool) {
		for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal(what)
			}
		}
	}
	// A third search starts only once the first two have passed over the copy.
	eventually("never searched", func() bool {
		if reached() {
			t.Fatal("moved to a copy of the hub")
		}
		return len(searched) >= 3
	})
	hubIsBack.Store(true)
	eventually("never reached the queue at its new address", reached)
	eventually("the new address was not saved", func() bool {
		cfg, err := client.ReadInstalled(config)
		j, jerr := client.ReadJoining(n.JoiningFile)
		return err == nil && jerr == nil && cfg.Queue == hub.URL && j.Address == hub.URL && j.Token == "own" && cfg.Host == "m-1"
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := command.Call(ctx, http.MethodGet, "/api/ping", nil, nil); err != nil {
		t.Fatalf("a command begun before the move: %v", err)
	}
	// The owner says the copy replaces the hub.
	if err := Claim(filepath.Join(copied, "queue.db"), io.Discard); err != nil {
		t.Fatal(err)
	}
	if !isOriginalAt(ctx, copy.URL, pin) {
		t.Fatal("a claimed copy still isn't followed")
	}
}

// A hub started before its network is announced once it can be. A copy isn't
// announced, and two hubs on one computer have different names.
func TestAdvertiseKeepsTrying(t *testing.T) {
	oldAnnounce, oldBrowse := announce, browseFor
	t.Cleanup(func() { announce, browseFor = oldAnnounce, oldBrowse })
	browseFor = 5 * time.Millisecond
	names, ended := make(chan string, 10), make(chan struct{}, 10)
	tries := 0
	announce = func(name string, _ int, _ string) (interface{ Shutdown() }, error) {
		if tries++; tries < 3 {
			return nil, errors.New("no network")
		}
		names <- name
		return announced(ended), nil
	}
	var copied atomic.Bool
	stop := Advertise(1, strings.Repeat("ab", 32), copied.Load)
	name := <-names
	copied.Store(true)
	<-ended // a copy goes quiet
	copied.Store(false)
	<-names
	stop()
	<-ended
	if long := announcedName(strings.Repeat("h", 80), strings.Repeat("cd", 32)); len(long) != 63 || long[54:] != "-cdcdcdcd" || !strings.HasSuffix(name, "-abababab") {
		t.Fatalf("names %q and %q", name, long)
	}
}

type announced chan struct{}

func (a announced) Shutdown() { a <- struct{}{} }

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
	f := &follower{home: at, at: at, others: func() []string { return nil }, moved: func(to string) { t.Errorf("moved to %s", to) }}
	f.original = func(context.Context, string) bool { return true }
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

// Addresses with no way to them don't use up the time for the one that works.
func TestSearchAsksEveryAddressAtOnce(t *testing.T) {
	origins := make(chan string, 9)
	for range 8 {
		origins <- "https://nowhere"
	}
	origins <- "https://hub"
	close(origins)
	f := &follower{original: func(ctx context.Context, origin string) bool {
		if origin != "https://hub" {
			<-ctx.Done()
			return false
		}
		return true
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if got := f.first(ctx, origins); got != "https://hub" {
		t.Fatalf("found %q", got)
	}
}
