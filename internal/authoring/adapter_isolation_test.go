package authoring

import (
	"strings"
	"testing"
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
	// A flat native recipe lowers to variants; the entry keeps its isolation.
	// Retired registration fields are ignored for one release.
	e := a.Entries["work"]
	e.Setup = []string{"true"}
	e.Version, e.Purpose = "1", "native isolation fixture"
	e.Checks.Qualification = []string{"sh", "check.sh"}
	a.Entries["work"] = e
	p, _, err = SelectEntry(a, "work")
	if err != nil || len(p.Variants) == 0 || p.Work != "work" || p.Isolation != "unsandboxed" || p.Reason != reason || len(p.Variants[0].Setup) != 1 {
		t.Fatal("variant entry lost its isolation", p, err)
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
