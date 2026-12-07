package authoring

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
	"mycelium/internal/myce"
)

const testCPUAdapter = `schema: 1
project: adapter-fixture
default: work
entries:
  work:
    source: {directory: "source"}
    run: {command: [sh, run.sh]}
    needs: {cpu_cores: 1, memory_gb: 0.25, platform: cpu}
    targets: [{os: linux, arch: amd64, platform: cpu}]
    outputs: {result: results}
    checks: {result: [test, -s, result]}
`

func TestAdapterDeclaredIsolation(t *testing.T) {
	const reason = "stage needs host IPC"
	data := strings.Replace(testCPUAdapter, "    source:", "    isolation: unsandboxed\n    reason: "+reason+"\n    source:", 1)
	a, err := DecodeAdapter([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	p, _, err := SelectEntry(a, "work")
	if err != nil || p.Isolation != "unsandboxed" || p.Reason != reason {
		t.Fatal("flat entry lost isolation", p, err)
	}
	// MY-54: the advanced section is the authored home; the deprecated
	// top-level form above yields the same frozen entry for one release.
	nested := strings.Replace(testCPUAdapter, "    source:", "    advanced: {isolation: unsandboxed, reason: "+reason+"}\n    source:", 1)
	advanced, err := DecodeAdapter([]byte(nested))
	if err != nil {
		t.Fatal(err)
	}
	_, frozenNested, err := SelectEntry(advanced, "work")
	_, frozenFlat, flatErr := SelectEntry(a, "work")
	if err != nil || flatErr != nil || string(frozenNested) != string(frozenFlat) {
		t.Fatal("advanced and top-level placement froze differently", err, flatErr)
	}
	// Exercise a variant entry and the actual extension author schema.
	e := a.Entries["work"]
	e.Version, e.Purpose = "1", "native isolation fixture"
	e.Variants = []Variant{{Target: e.Targets[0], Needs: e.Needs, Execution: myce.ExecutionSpec{Main: myce.ExecutionMember{Command: e.Run.Command}},
		Checks:    Checks{Qualification: []string{"sh", "check.sh"}},
		Baselines: map[string]myce.ExtensionBaseline{"extension:work": {Input: "baseline", Output: "baseline", Measure: "exact", Native: "synthetic", Variation: "exact"}}}}
	e.Run, e.Needs, e.Targets, e.Checks = myce.RunSpec{}, myce.ResourceNeeds{}, nil, EntryChecks{}
	a.Entries["work"] = e
	p, _, err = SelectEntry(a, "work")
	if err != nil || p.Native == nil || p.Native.Isolation != "unsandboxed" || p.Native.Reason != reason || p.Isolation != "" || p.Reason != "" {
		t.Fatal("native registration lost ownership of isolation", p, err)
	}
	b, err := yaml.Marshal(p.Native)
	if err != nil || !strings.Contains(string(b), "isolation: unsandboxed") || !strings.Contains(string(b), "reason: "+reason) || strings.Contains(string(b), "sandbox_default") {
		t.Fatal("native authored schema lost isolation or exposed registration metadata", string(b), err)
	}
	for _, bad := range []string{
		strings.Replace(data, "unsandboxed", "invalid", 1),
		strings.Replace(data, reason, "'  '", 1),
	} {
		if _, err := DecodeAdapter([]byte(bad)); err == nil {
			t.Error("invalid entry isolation accepted")
		}
	}
}
