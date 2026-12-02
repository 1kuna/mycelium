package authoring

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const inputsSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
const inputsRevision = "0123456789abcdef0123456789abcdef01234567"

// One inputs map (single-path item 6): the retired spellings and the new one
// decode to the same spec, the converter rewrites one into the other, and an
// adapter entry's canonical bytes (its submission identity) do not change.
func TestInputsMapLowersAndConverts(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	oldJob := write("old.yaml", `name: job
project: p
run: {command: [sh, run.sh]}
inputs: {run.sh: run.sh}
# shared data stays on the NAS
shared_inputs:
  corpus: {nas: data/corpus.bin, sha256: `+inputsSHA+`, size_bytes: 3}
model_snapshots:
  llm: {repo: org/model, revision: `+inputsRevision+`, files: [config.json]}
`)
	before, err := ReadJobSpec(oldJob)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := ConvertInputs(oldJob)
	if err != nil {
		t.Fatal(err)
	}
	text := string(plan.YAML)
	if strings.Contains(text, "shared_inputs") || strings.Contains(text, "model_snapshots") || !strings.Contains(text, "hub: org/model") || !strings.Contains(text, "# shared data stays on the NAS") {
		t.Fatalf("converted job:\n%s", text)
	}
	after, err := ReadJobSpec(write("new.yaml", text))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) || after.Inputs["run.sh"] != "run.sh" || after.SharedInputs["corpus"].NAS != "data/corpus.bin" || after.ModelSnapshots["llm"].Repo != "org/model" {
		t.Fatalf("lowered specs differ:\n%+v\n%+v", before, after)
	}

	adapter := func(inputs string) []byte {
		data, err := os.ReadFile(write("adapter.yaml", `project: p
entries:
  a: &shared
    source: {directory: .}
    run: {command: [sh, run.sh]}
`+inputs+`
  b: *shared
`))
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	oldAdapter := adapter(`    shared_inputs: {corpus: {local: data.bin}}
    model_snapshots: {llm: {repo: org/model, revision: ` + inputsRevision + `}}`)
	newAdapter := adapter(`    inputs:
      corpus: {local: data.bin}
      llm: {hub: org/model, revision: ` + inputsRevision + `}`)
	for _, entry := range []string{"a", "b"} {
		var canonical [2][]byte
		for i, data := range [][]byte{oldAdapter, newAdapter} {
			decoded, err := DecodeAdapter(data)
			if err != nil {
				t.Fatal(err)
			}
			if _, canonical[i], err = SelectEntry(decoded, entry); err != nil {
				t.Fatal(err)
			}
		}
		if string(canonical[0]) != string(canonical[1]) {
			t.Fatalf("entry %s identity changed:\n%s\n%s", entry, canonical[0], canonical[1])
		}
	}

	for name, body := range map[string]string{
		"path-like name": "inputs: {data/x.bin: {nas: x.bin, sha256: " + inputsSHA + ", size_bytes: 1}}\n",
		"declared twice": "inputs: {x: {nas: x.bin, sha256: " + inputsSHA + ", size_bytes: 1}}\nshared_inputs: {x: {nas: x.bin, sha256: " + inputsSHA + ", size_bytes: 1}}\n",
		"hub with hash":  "inputs: {m: {hub: org/model, revision: " + inputsRevision + ", sha256: " + inputsSHA + "}}\n",
	} {
		if _, err := ReadJobSpec(write("bad.yaml", "name: job\nproject: p\nrun: {command: [true]}\n"+body)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
