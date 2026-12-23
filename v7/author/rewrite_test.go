package author

import (
	"encoding/json"
	"strings"
	"testing"
)

// A rewritten file must lower to the job its old fields described, including
// what each entry inherits through a merge.
func TestRewrite(t *testing.T) {
	const old = `project: p
entries:
  base: &base
    # Why this command exists.
    run: {command: [python3, a.py]}
    targets: [{os: linux, arch: amd64, platform: cuda}]
    job_priority: low
    shared_inputs: &data
      seed: {sha256: AAAA, size_bytes: 3}
      corpus: {nas: data/c.tar, sha256: BBBB, size_bytes: 9}
    advanced:
      preemptible: true
      # The renderer needs EGL.
      pin: {host: h1, reason: "architecture: EGL"}
      requirement_reasons: {needs.memory_gb: measured}
    needs: {platform: cuda, memory_gb: 4}
  child:
    <<: *base
    inputs: {a.py: a.py}
    model_snapshots:
      llm: {repo: o/m, revision: r}
    advanced:
      excluded_machines: [h2]
      requirement_reasons: {targets: only build}
  plain:
    shared_inputs: *data
    run: {command: [make]}
`
	sum := func(s string) string {
		return strings.ReplaceAll(strings.ReplaceAll(s, "AAAA", strings.Repeat("a", 64)), "BBBB", strings.Repeat("b", 64))
	}
	if _, err := decodeAdapter([]byte(sum(old))); err == nil || !strings.Contains(err.Error(), `advanced.pin.host is now placement.machines: ["h1"]`) {
		t.Fatalf("old fields were not refused with their replacement: %v", err)
	}
	out, _, err := Rewrite([]byte(sum(old)))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "# Why this command exists.\n    run: {command: [python3, a.py]}\n") {
		t.Fatalf("an untouched line changed:\n%s", out)
	}
	a, err := decodeAdapter(out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	seed, corpus := `"seed":{"sha256":"AAAA","size_bytes":3}`, `"corpus":{"nas":"data/c.tar","sha256":"BBBB","size_bytes":9}`
	for name, want := range map[string]string{
		"base": `{"targets":[{"os":"linux","arch":"amd64","platform":"cuda"}],"allowed_machines":["h1"],"job_priority":"low",
			"requirement_reasons":{"host":"architecture: EGL","needs.memory_gb":"measured"},"shared_inputs":{` + corpus + `,` + seed + `}}`,
		"child": `{"targets":[{"os":"linux","arch":"amd64","platform":"cuda"}],"excluded_machines":["h2"],"job_priority":"low",
			"requirement_reasons":{"targets":"only build"},"inputs":{"a.py":"a.py"},"shared_inputs":{` + corpus + `,` + seed + `},
			"model_snapshots":{"llm":{"repo":"o/m","revision":"r"}}}`,
		"plain": `{"shared_inputs":{` + corpus + `,` + seed + `}}`,
	} {
		var expected, got map[string]any
		if err := json.Unmarshal([]byte(sum(want)), &expected); err != nil {
			t.Fatal(err)
		}
		data, _ := json.Marshal(a.Entries[name].Spec)
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatal(err)
		}
		for _, field := range []string{"targets", "allowed_machines", "excluded_machines", "job_priority", "requirement_reasons", "inputs", "files", "shared_inputs", "model_snapshots"} {
			w, _ := json.Marshal(expected[field])
			if g, _ := json.Marshal(got[field]); string(g) != string(w) {
				t.Errorf("%s.%s: got %s, want %s", name, field, g, w)
			}
		}
	}
	if t.Failed() {
		t.Logf("rewritten:\n%s", out)
	}
	const clash = "run: {command: [a]}\ninputs: {x: x}\nmodel_snapshots: {x: {repo: o/m, revision: r}}\n"
	if _, _, err := Rewrite([]byte(clash)); err == nil || !strings.Contains(err.Error(), "same name") {
		t.Fatalf("two inputs with one name were joined: %v", err)
	}
}
