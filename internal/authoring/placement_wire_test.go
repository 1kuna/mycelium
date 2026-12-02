package authoring

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// mainHostListWire is what main 81f871725 froze for these adapter entries: the
// default submission key and the SHA-256 of the job spec sent to the queue.
// Host lists are sent exactly as main sends them, including when later
// arguments or checks add a worker-local path, so receipts and retries keep
// their keys. The pin form of the reasoned list freezes to the same job.
var mainHostListWire = map[string][2]string{
	"preference-local-arg":   {"profile-8bd2180b83220c8d5eaa788c4ac6ebef4a9801ad37ec99670440d619485ee40c", "5fd62beac2eed0a4bdbbe1b90170b2024d53850a859a6b3d09f57c5f188c50ad"},
	"preference-local-check": {"profile-218614956ebdc7608373d91ddf862d92e97fcaa8838eb2675ed9b47605aa039a", "439453ab5e1a685bd965232e079b1ed43d83a85a8699218f6f6d62ca270d95fb"},
	"preference":             {"profile-07f12dbe84f7a9c7b60d3124515657188ff4da1f2127694bc6872dc97c08ffd0", "de3adbba624264a43cf1a73d71344cecc1b59a9e63c32994f75d5b777e35aa6c"},
	"reasoned":               {"profile-465e1fee22d143d56e58d4f713711e17e230ca2b5c56b916630ae9b40ae09b54", "d74b8bddb4c4a8144c7800115754a00e5e4023614c7e1247713b754b3bdf8b93"},
}

func TestHostListSubmissionMatchesMain(t *testing.T) {
	const reasoned = "advanced: {allowed_machines: [fixture-host], requirement_reasons: {host: 'data_residency: fixture'}}"
	for _, c := range []struct {
		name, field, as string
		args            []string
	}{
		{"preference-local-arg", "advanced: {allowed_machines: [fixture-host]}", "", []string{"/srv/fixture/private"}},
		{"preference-local-check", "advanced: {allowed_machines: [fixture-host]}\n    checks: {result: [/srv/fixture/check]}", "", nil},
		{"preference", "advanced: {allowed_machines: [fixture-host], excluded_machines: [other-host]}", "", nil},
		{"reasoned", reasoned, "", nil},
		{"pin", "advanced: {pin: {host: fixture-host, reason: 'data_residency: fixture'}}", "reasoned", nil},
	} {
		root := t.TempDir()
		if err := os.Mkdir(filepath.Join(root, "source"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "source", "fixture"), []byte("fixture"), 0o600); err != nil {
			t.Fatal(err)
		}
		a, err := DecodeAdapter([]byte("project: fixture\nentries:\n  fixture:\n    source: {directory: source}\n    run: {command: [echo]}\n    " + c.field + "\n"))
		if err != nil {
			t.Fatal(c.name, err)
		}
		entry, data, err := SelectEntry(a, "")
		if err != nil {
			t.Fatal(c.name, err)
		}
		plan, err := PlanSubmission(t.Context(), root, entry, data, c.args, nil, SubmissionOverrides{})
		if err != nil {
			t.Fatal(c.name, err)
		}
		key, err := plan.Identify(t.Context(), "")
		if err != nil {
			t.Fatal(c.name, err)
		}
		frozen, err := plan.Freeze(t.Context(), t.TempDir(), key)
		if err != nil {
			t.Fatal(c.name, err)
		}
		wire, err := json.Marshal(frozen.Spec)
		if err != nil {
			t.Fatal(c.name, err)
		}
		sum := sha256.Sum256(wire)
		got := [2]string{key, hex.EncodeToString(sum[:])}
		want := c.name
		if c.as != "" {
			want = c.as
		}
		if os.Getenv("MYCE_RECORD_HOST_LIST_WIRE") == "1" {
			t.Logf("%q: {%q, %q},", c.name, got[0], got[1])
		} else if got != mainHostListWire[want] {
			t.Errorf("%s: key and wire digest %v, main froze %v; wire %s", c.name, got, mainHostListWire[want], wire)
		}
	}
}
