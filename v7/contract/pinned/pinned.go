// Package pinned checks consumer replies against published schemas. The
// versioned copies under schemas and examples preserve the r6.10 and r6.77
// contracts byte for byte. Current job replies use the public job-v2 schema;
// the unchanged reply kinds still use their pinned schemas.
package pinned

import (
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"

	validate "github.com/santhosh-tekuri/jsonschema/v6"

	"mycelium/docs/schemas"
)

//go:embed schemas/*.json
var files embed.FS

// Kind names a reply shape and version.
type Kind string

const (
	Job       Kind = "job-v2"
	Cancel    Kind = "cancel-ack-v1"
	Error     Kind = "error-v1"
	FileStore Kind = "file-store-v1"
	Disk      Kind = "disk-volume-v1"
	Ledger    Kind = "job-ledger-v1"
	JobsPage  Kind = "status-jobs-page-v1"
)

var compiled = sync.OnceValues(func() (map[Kind]map[string]*validate.Schema, error) {
	out := map[Kind]map[string]*validate.Schema{}
	load := func(source embed.FS, pattern string) error {
		names, err := fs.Glob(source, pattern)
		if err != nil {
			return err
		}
		for _, filename := range names {
			name := path.Base(filename)
			data, err := source.ReadFile(filename)
			if err != nil {
				return err
			}
			doc, err := validate.UnmarshalJSON(strings.NewReader(string(data)))
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			c := validate.NewCompiler()
			c.AssertFormat()
			url := "https://schemas.invalid/" + name
			if err := c.AddResource(url, doc); err != nil {
				return err
			}
			schema, err := c.Compile(url)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			reply := name
			if _, rest, ok := strings.Cut(name, "_"); ok {
				reply = rest
			}
			kind := Kind(strings.TrimSuffix(reply, ".schema.json"))
			if out[kind] == nil {
				out[kind] = map[string]*validate.Schema{}
			}
			out[kind][name] = schema
		}
		return nil
	}
	if err := load(files, "schemas/*.json"); err != nil {
		return nil, err
	}
	if err := load(schemas.JobReplies, "*.schema.json"); err != nil {
		return nil, err
	}
	return out, nil
})

// Check validates one reply body against its published schemas.
func Check(kind Kind, body []byte) error {
	all, err := compiled()
	if err != nil {
		return err
	}
	schemas := all[kind]
	if len(schemas) == 0 {
		return fmt.Errorf("no schema for %s", kind)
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
