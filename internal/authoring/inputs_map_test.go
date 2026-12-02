package authoring

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"mycelium/internal/myce"

	"gopkg.in/yaml.v3"
)

const inputsSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
const inputsRevision = "0123456789abcdef0123456789abcdef01234567"
const inputsStored = "{sha256: " + inputsSHA + ", size_bytes: 3}"

func inputsWrite(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

// One inputs map (single-path item 6): the retired spellings and the new one
// decode to the same spec, the converter rewrites one into the other, and an
// adapter entry's canonical bytes (its submission identity) do not change.
func TestInputsMapLowersAndConverts(t *testing.T) {
	dir := t.TempDir()
	oldJob := inputsWrite(t, dir, "old.yaml", `name: job
project: p
run: {command: [sh, run.sh]}
inputs: {run.sh: run.sh}
# shared data stays on the NAS
shared_inputs: # read in place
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
	if strings.Contains(text, "shared_inputs") || strings.Contains(text, "model_snapshots") || !strings.Contains(text, "hub: org/model") ||
		!strings.Contains(text, "# shared data stays on the NAS") || !strings.Contains(text, "# read in place") {
		t.Fatalf("converted job:\n%s", text)
	}
	after, err := ReadJobSpec(inputsWrite(t, dir, "new.yaml", text))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) || after.Inputs["run.sh"] != "run.sh" || after.SharedInputs["corpus"].NAS != "data/corpus.bin" || after.ModelSnapshots["llm"].Repo != "org/model" {
		t.Fatalf("lowered specs differ:\n%+v\n%+v", before, after)
	}

	adapter := func(inputs string) []byte {
		return []byte(`project: p
entries:
  a: &shared
    source: {directory: .}
    run: {command: [sh, run.sh]}
` + inputs + `
  b: *shared
`)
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
	converted, err := ConvertInputs(inputsWrite(t, dir, "adapter.yaml", string(oldAdapter)))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(converted.YAML, []byte("&shared")) || !bytes.Contains(converted.YAML, []byte("*shared")) {
		t.Fatalf("entry anchor lost:\n%s", converted.YAML)
	}
}

// A spec without data inputs decodes exactly as the previous strict reader
// did, merge keys and aliases included, and everything that reader refused
// is still refused once data inputs are present.
func TestInputsMapKeepsStrictYAML(t *testing.T) {
	strict := func(body string, value any) error {
		d := yaml.NewDecoder(strings.NewReader(body))
		d.KnownFields(true)
		return d.Decode(value)
	}
	lowered := func(body string, value any) error {
		return decodeAuthored([]byte(body), value, "one", func(n *yaml.Node) error {
			root := documentRoot(n)
			if yamlHas(root, "entries") {
				return lowerEntryInputs(n, map[string][]string{})
			}
			_, err := myce.LowerAuthoredInputs(root)
			return err
		})
	}
	const job = "name: job\nproject: p\nrun: {command: [true]}\n"
	for label, body := range map[string]string{
		"scalar inputs merged and extended": `project: p
entries:
  a: {run: {command: [true]}, inputs: &files {config: config.json}}
  b: {run: {command: [true]}, inputs: {<<: *files, extra: extra.json}}
`,
		"scalar inputs reused as env": `project: p
entries:
  a: {run: {command: [true]}, inputs: &files {CONFIG: config.json}}
  b: {run: {command: [true], env: *files}}
`,
		"legacy map anchored across entries": `project: p
entries:
  a: {run: {command: [true]}, shared_inputs: &data {corpus: ` + inputsStored + `}}
  b: {run: {command: [true]}, shared_inputs: *data}
`,
		"merge sources, first wins": `project: p
entries:
  a: {run: {command: [true]}, inputs: &one {x: one.json}}
  b: {run: {command: [true]}, inputs: &two {x: two.json, y: y.json}}
  c: {run: {command: [true]}, inputs: {<<: [*one, *two], z: z.json}}
`,
		"legacy invalid type":     job + "shared_inputs: bogus\n",
		"duplicate scalar input":  job + "inputs:\n  a: a\n  a: b\n",
		"duplicate top-level key": job + "inputs: {a: a}\ninputs: {b: b}\n",
		"unknown field via merge": "project: p\nentries:\n  a: &a {run: {command: [true]}, bogus: 1}\n  b: {<<: *a}\n",
		"merge of a scalar":       job + "inputs: {<<: bogus}\n",
		"null legacy field":       job + "shared_inputs:\n",
	} {
		t.Run(label, func(t *testing.T) {
			var oldValue, newValue any = &Adapter{}, &Adapter{}
			if !strings.HasPrefix(body, "project: p\nentries:") {
				oldValue, newValue = &myce.Spec{}, &myce.Spec{}
			}
			oldErr, newErr := strict(body, oldValue), lowered(body, newValue)
			if (oldErr == nil) != (newErr == nil) || oldErr == nil && !reflect.DeepEqual(oldValue, newValue) {
				t.Fatalf("previous reader: %v %+v\nnow: %v %+v", oldErr, oldValue, newErr, newValue)
			}
		})
	}

	dir := t.TempDir()
	for label, body := range map[string]string{
		"path-like name":              "inputs: {data/x.bin: " + inputsStored + "}\n",
		"declared twice":              "inputs: {x: " + inputsStored + "}\nshared_inputs: {x: " + inputsStored + "}\n",
		"hub with hash":               "inputs: {m: {hub: org/model, revision: " + inputsRevision + ", sha256: " + inputsSHA + "}}\n",
		"duplicate scalar and object": "inputs:\n  corpus: config\n  corpus: " + inputsStored + "\n",
		"duplicate shared and hub":    "inputs:\n  corpus: " + inputsStored + "\n  corpus: {hub: org/model, revision: " + inputsRevision + "}\n",
		"invalid legacy beside new":   "shared_inputs: bogus\ninputs: {corpus: " + inputsStored + "}\n",
		"duplicate top-level inputs":  "inputs: {corpus: " + inputsStored + "}\ninputs: {config: config}\n",
	} {
		if _, err := ReadJobSpec(inputsWrite(t, dir, "bad.yaml", job+body)); err == nil {
			t.Errorf("%s: accepted", label)
		}
	}

	merged, err := DecodeAdapter([]byte(`project: p
entries:
  a: {source: {directory: .}, run: {command: [true]}, inputs: &files {config: config.json, corpus: ` + inputsStored + `}}
  b: {source: {directory: .}, run: {command: [true], env: {X: y}}, inputs: {<<: *files, extra: extra.json}}
`))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b"} {
		e := merged.Entries[name]
		if e.Inputs["config"] != "config.json" || e.SharedInputs["corpus"].SHA256 != inputsSHA || len(e.Inputs) != map[string]int{"a": 1, "b": 2}[name] {
			t.Fatalf("entry %s: inputs %v shared %v", name, e.Inputs, e.SharedInputs)
		}
	}
}

// The converter keeps what the author shares through anchors, or refuses.
func TestInputsMapConverterKeepsOrRefusesAnchors(t *testing.T) {
	dir := t.TempDir()
	const job = "name: job\nproject: p\nrun: {command: [true]}\n"
	kept, err := ConvertInputs(inputsWrite(t, dir, "alias.yaml", job+"inputs: {first: &blob "+inputsStored+"}\nshared_inputs: {second: *blob}\n"))
	if err != nil || !bytes.Contains(kept.YAML, []byte("*blob")) {
		t.Fatalf("alias not kept: %v\n%s", err, kept.YAML)
	}
	_, err = ConvertInputs(inputsWrite(t, dir, "anchored.yaml", `project: p
entries:
  a: {source: {directory: .}, run: {command: [true]}, shared_inputs: &data {corpus: `+inputsStored+`}}
  b: {source: {directory: .}, run: {command: [true]}, shared_inputs: *data}
`))
	var refused *ConversionRefused
	if !errors.As(err, &refused) || !strings.Contains(err.Error()+refused.Problems[0].Error(), "anchor") {
		t.Fatalf("anchored legacy map: %v", err)
	}
	path := inputsWrite(t, dir, "apply.yaml", job+"shared_inputs: {corpus: "+inputsStored+"}\n")
	plan, err := ConvertInputs(path)
	if err != nil {
		t.Fatal(err)
	}
	backup, err := plan.ApplyInPlace(path)
	if err != nil {
		t.Fatal(err)
	}
	written, _ := os.ReadFile(path)
	saved, _ := os.ReadFile(backup)
	if !bytes.Equal(written, plan.YAML) || !strings.Contains(string(saved), "shared_inputs") || strings.HasPrefix(backup, dir) {
		t.Fatalf("in-place apply: backup %s\n%s", backup, written)
	}
	os.Remove(backup)
	if _, err := plan.ApplyInPlace(path); err == nil {
		t.Fatal("applied a plan to a file that changed since it was planned")
	}
}

func yamlHas(n *yaml.Node, key string) bool {
	for i := 0; n.Kind == yaml.MappingNode && i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			return true
		}
	}
	return false
}
