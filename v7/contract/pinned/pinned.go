// Package pinned holds the consumer schemas clients already in production
// validate v7 replies against, byte for byte as they were published (file
// names are SOURCE_KIND.schema.json):
// r6.77's docs/schemas, r6.10's job schema (SDKs pinned at r6.10), and the
// consumer-pinned job schema r6.77's own conformance test carried. v7
// promised these replies unchanged (spec §3), so every job reply must
// satisfy every one of them. Tests use Check; nothing in the binary imports
// this package.
package pinned

import (
	"embed"
	"encoding/json"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"

	validate "github.com/santhosh-tekuri/jsonschema/v6"
)

//go:embed schemas/*.json
var files embed.FS

// Kind names a reply shape; each maps to every pinned schema for it.
type Kind string

const (
	Job       Kind = "job-v1"
	Cancel    Kind = "cancel-ack-v1"
	Error     Kind = "error-v1"
	FileStore Kind = "file-store-v1"
	Disk      Kind = "disk-volume-v1"
	Ledger    Kind = "job-ledger-v1"
	JobsPage  Kind = "status-jobs-page-v1"
	schemaDir      = "schemas"
)

var compiled = sync.OnceValues(func() (map[Kind]map[string]*validate.Schema, error) {
	entries, err := files.ReadDir(schemaDir)
	if err != nil {
		return nil, err
	}
	out := map[Kind]map[string]*validate.Schema{}
	for _, e := range entries {
		name := e.Name()
		data, err := files.ReadFile(path.Join(schemaDir, name))
		if err != nil {
			return nil, err
		}
		doc, err := validate.UnmarshalJSON(strings.NewReader(string(data)))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		c := validate.NewCompiler()
		c.AssertFormat()
		url := "https://schemas.invalid/" + name
		if err := c.AddResource(url, doc); err != nil {
			return nil, err
		}
		s, err := c.Compile(url)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		_, rest, _ := strings.Cut(name, "_")
		kind := Kind(strings.TrimSuffix(rest, ".schema.json"))
		if out[kind] == nil {
			out[kind] = map[string]*validate.Schema{}
		}
		out[kind][name] = s
	}
	return out, nil
})

// Check validates one reply body against every pinned schema for kind.
func Check(kind Kind, body []byte) error {
	all, err := compiled()
	if err != nil {
		return err
	}
	schemas := all[kind]
	if len(schemas) == 0 {
		return fmt.Errorf("no pinned schema for %s", kind)
	}
	doc, err := validate.UnmarshalJSON(strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	var failed []string
	for _, name := range slices.Sorted(maps.Keys(schemas)) {
		if err := schemas[name].Validate(doc); err != nil {
			failed = append(failed, name+": "+err.Error())
		}
	}
	if failed != nil {
		return fmt.Errorf("%s", strings.Join(failed, "\n"))
	}
	return nil
}

// CheckValue marshals v and checks it.
func CheckValue(kind Kind, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return Check(kind, data)
}

//go:embed examples/*.json
var examples embed.FS

// Example is r6.77's published example reply docs/schemas/examples/NAME.json,
// decoded: what r6.77 answered in that situation.
func Example(name string) (map[string]any, error) {
	data, err := examples.ReadFile(path.Join("examples", "r6.77_"+name+".json"))
	if err != nil {
		return nil, err
	}
	var v map[string]any
	return v, json.Unmarshal(data, &v)
}

// Examples names every r6.77 example reply.
func Examples() []string {
	entries, _ := examples.ReadDir("examples")
	var out []string
	for _, e := range entries {
		out = append(out, strings.TrimSuffix(strings.TrimPrefix(e.Name(), "r6.77_"), ".json"))
	}
	return out
}
