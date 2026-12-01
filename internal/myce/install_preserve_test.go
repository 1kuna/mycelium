package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"

	"strings"
	"testing"
)

func preserveWorkerFixture(t *testing.T) (ServiceConfig, string) {
	t.Helper()
	home := t.TempDir()
	c, err := PlanInstall("worker", home, "", home, "http://queue.invalid", "fixture", Detection{OS: "linux", Arch: "amd64", Platform: "fake", MemoryMode: "fixed", MemoryGB: 2})
	if err != nil {
		t.Fatal(err)
	}
	c.HostID = "fixture-host"
	c.AllowDeviceless = true
	source := filepath.Join(home, "source")
	if err = os.WriteFile(source, []byte("first binary"), 0700); err != nil {
		t.Fatal(err)
	}
	return c, source
}
func fakeInstallManager(c ServiceConfig) func(context.Context, string, ...string) ([]byte, error) {
	return func(_ context.Context, name string, args ...string) ([]byte, error) {
		if name == "systemctl" && len(args) == 3 && args[1] == "show" {
			return installUnitObservation(c), nil
		}
		return nil, nil
	}
}

func installUnitObservation(c ServiceConfig) []byte {
	return []byte("FragmentPath=" + c.Service + "\nDropInPaths=\nActiveState=active\nSlice=" + c.workerSlice() + "\nOOMScoreAdjust=0\nControlGroup=/user.slice/" + c.workerSlice() + "/" + filepath.Base(c.Service) + "\n")
}

func TestInstallRepairsJoiningAddressWithSavedPin(t *testing.T) {
	for _, tc := range []string{"new address", "config already updated", "wrong pin"} {
		t.Run(tc, func(t *testing.T) {
			c, source := preserveWorkerFixture(t)
			server, authority := joiningTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/ping" || r.Header.Get("Authorization") != "Bearer throwaway-test-only" {
					w.WriteHeader(http.StatusUnauthorized)
				}
			}))
			address := server.URL
			c.Queue = "https://old-queue.invalid:7443"
			c.JoiningFile = filepath.Join(c.NAS, "invitation.json")
			authority.Address = c.Queue
			if err := WriteInvitation(c.JoiningFile, authority); err != nil {
				t.Fatal(err)
			}
			if err := Install(t.Context(), c, source, "", fakeInstallManager(c)); err != nil {
				t.Fatal(err)
			}
			c, err := ReadServiceConfig(c.Config)
			if err != nil {
				t.Fatal(err)
			}
			if tc == "config already updated" {
				c.Queue = address
				data, err := json.Marshal(c)
				if err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(c.Config, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			before := map[string][]byte{}
			for _, path := range []string{c.Config, c.JoiningFile, c.Binary, c.Service} {
				before[path], err = os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
			}
			if tc == "wrong pin" {
				untrusted, _ := joiningTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					t.Error("sent an authenticated request to an untrusted queue")
				}))
				address = untrusted.URL
			}
			c.Queue = address
			err = Install(t.Context(), c, source, "", fakeInstallManager(c))
			if tc == "wrong pin" {
				if !errors.Is(err, errJoiningIdentity) || !strings.Contains(err.Error(), "saved certificate pin") {
					t.Fatalf("expected a pinned identity refusal: %v", err)
				}
				for path, want := range before {
					if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
						t.Fatal("refused repair changed installed files", err)
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			saved, err := ReadServiceConfig(c.Config)
			if err != nil || saved.Queue != address {
				t.Fatal("repaired worker config did not save the address", err)
			}
			got, err := ReadInvitation(c.JoiningFile)
			authority.Address = address
			if err != nil || got != authority {
				t.Fatal("repaired joining file lost the address or changed the authority", err)
			}
		})
	}
}
