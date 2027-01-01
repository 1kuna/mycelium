package cli

import (
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/pour"
)

func TestSavedPixiEntryPlacementAndIdentity(t *testing.T) {
	// A release binary can stand in for the first or second client. CI
	// exercises the same wire and placement checks with its current client.
	older := os.Getenv("MYCE_TEST_OLDER_CLIENT")
	if older != "" {
		var err error
		older, err = filepath.Abs(older)
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, platforms, targets string
		mac                      bool
	}{
		{"strings", "'linux-64', 'osx-arm64'", "", true},
		{"named", "'linux-64', {name = 'mac', platform = 'osx-arm64'}", "", true},
		{"explicit", "'linux-64', {name = 'mac', platform = 'osx-arm64'}", "\n    targets: [{os: linux, arch: amd64}]", false},
	} {
		for _, oldFirst := range []bool{true, false} {
			if older == "" && !oldFirst {
				continue
			}
			order := "older-first"
			if !oldFirst {
				order = "current-first"
			}
			t.Run(tc.name+"/"+order, func(t *testing.T) {
				dir := project(t)
				t.Chdir(dir)
				for name, data := range map[string]string{
					".mycelium/adapter.yaml": "project: example\nentries:\n  report:\n    run: {command: [sh, -c, 'echo report']}\n    environment: {backend: pixi, lock_file: pixi.lock}" + tc.targets + "\n",
					"pixi.toml":              "[workspace]\nplatforms = [" + tc.platforms + "]\n",
					"pixi.lock":              "version: 7\nenvironments: {}\npackages: []\n",
				} {
					if err := os.WriteFile(name, []byte(data), 0644); err != nil {
						t.Fatal(err)
					}
				}
				commitProject(t, dir)

				state := t.TempDir()
				blobs, err := files.OpenStore(filepath.Join(state, "blobs"), 0)
				if err != nil {
					t.Fatal(err)
				}
				var snapshot contract.Snapshot
				q, err := core.Open(core.Config{
					DB: filepath.Join(state, "queue.db"), Blobs: blobs,
					Clock: contract.NewFakeClock(time.Unix(1700000000, 0)), Planner: pour.New(),
					Variants: env.Variants, Register: env.Register,
					Show: func(s contract.Snapshot, _ contract.Plan, _ []contract.Observation) { snapshot = s },
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := q.Close(); err != nil {
						t.Error(err)
					}
				})
				server := httptest.NewServer(api.Handler(q, blobs, api.Options{Token: token}))
				t.Cleanup(server.Close)
				args := []string{"run", "--entry", "report", "--id-only", "--queue", server.URL}
				submit := func(useOlder bool) string {
					t.Helper()
					if useOlder && older != "" {
						cmd := exec.CommandContext(t.Context(), older, args...)
						cmd.Env = append(os.Environ(), contract.EnvToken+"="+token, "MYCE_NOTIFY=")
						out, err := cmd.Output()
						if exit, ok := err.(*exec.ExitError); ok {
							t.Fatalf("older client: %v (%s)", err, exit.Stderr)
						}
						if err != nil {
							t.Fatal(err)
						}
						return strings.TrimSpace(string(out))
					}
					out, diagnostic, code := runCLI(t, server.URL, "", args...)
					if code != 0 {
						t.Fatalf("current client exited %d: %s", code, diagnostic)
					}
					return strings.TrimSpace(out)
				}
				first := submit(oldFirst)
				// Author independently so the second client must use its own
				// default key and fingerprint, and the queue must deduplicate.
				if err := os.RemoveAll(".mycelium/receipts"); err != nil {
					t.Fatal(err)
				}
				if second := submit(!oldFirst); second != first || first == "" {
					t.Fatalf("replay returned %q, want %q", second, first)
				}
				if err := q.Tick(t.Context()); err != nil {
					t.Fatal(err)
				}
				if len(snapshot.Jobs) != 1 || snapshot.Jobs[0].ID != first {
					t.Fatalf("expected one job %s, found %d", first, len(snapshot.Jobs))
				}
				job := snapshot.Jobs[0]
				for _, system := range []struct {
					os, arch string
					allowed  bool
				}{{"linux", "amd64", true}, {"darwin", "arm64", tc.mac}, {"windows", "amd64", false}} {
					machine := contract.MachineView{Inventory: contract.Inventory{
						Kind:        contract.MachineKind{OS: system.os, Arch: system.arch, Platforms: []string{"cpu"}},
						LogicalCPUs: 8, Sandbox: []string{"fixture"}, SourceParts: true,
					}}
					allowed := false
					for _, v := range job.Variants {
						why, _ := job.Never(&v, &machine, true)
						allowed = allowed || why == ""
					}
					if allowed != system.allowed {
						t.Errorf("%s/%s eligible = %t, want %t", system.os, system.arch, allowed, system.allowed)
					}
				}
				if tc.targets == "" {
					_, diagnostic, code := runCLI(t, server.URL, "", append(args, "--class", "production")...)
					if code != 64 || !strings.Contains(diagnostic, "production entries declare explicit targets") {
						t.Fatalf("implicit production targets: exit %d, %s", code, diagnostic)
					}
				}
				t.Logf("one job %s; Linux=%t macOS=%t Windows=%t", first, true, tc.mac, false)
			})
		}
	}
}
