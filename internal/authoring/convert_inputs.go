package authoring

import (
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"

	"mycelium/internal/myce"

	"gopkg.in/yaml.v3"
)

// ConvertInputs rewrites a job spec's or adapter's shared_inputs and
// model_snapshots into inputs entries (single-path item 6). Comments and key
// order stay. The rewrite is refused unless both files decode to the same
// spec, so submission identity and keys don't change.
func ConvertInputs(path string) (Conversion, error) {
	f, err := os.Open(path)
	if err != nil {
		return Conversion{}, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if err != nil {
		return Conversion{}, err
	}
	if len(data) > 1<<20 {
		return Conversion{}, errors.New("description exceeds 1 MiB")
	}
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil {
		return Conversion{}, err
	}
	root := &document
	if root.Kind == yaml.DocumentNode && len(root.Content) == 1 {
		root = root.Content[0]
	}
	var specs []*yaml.Node
	adapter := false
	for i := 0; root.Kind == yaml.MappingNode && i+1 < len(root.Content); i += 2 {
		if root.Content[i].Value != "entries" || root.Content[i+1].Kind != yaml.MappingNode {
			continue
		}
		adapter = true
		seen := map[*yaml.Node]bool{}
		for k := 1; k < len(root.Content[i+1].Content); k += 2 {
			node := root.Content[i+1].Content[k]
			for node.Kind == yaml.AliasNode {
				node = node.Alias
			}
			if !seen[node] {
				seen[node] = true
				specs = append(specs, node)
			}
		}
	}
	if !adapter {
		specs = []*yaml.Node{root}
	}
	changed := false
	for _, spec := range specs {
		raised, err := myce.RaiseRetiredInputs(spec)
		if err != nil {
			return Conversion{}, &ConversionRefused{Problems: []error{err}}
		}
		changed = changed || raised
	}
	if !changed {
		return Conversion{YAML: data, Notes: []string{path + ": no shared_inputs or model_snapshots; nothing to rewrite"}}, nil
	}
	converted, err := yaml.Marshal(&document)
	if err != nil {
		return Conversion{}, err
	}
	before, after, err := decodeEither(adapter, data, converted)
	if err != nil {
		return Conversion{}, &ConversionRefused{Problems: []error{fmt.Errorf("rewritten inputs do not decode: %w", err)}}
	}
	if !reflect.DeepEqual(before, after) {
		return Conversion{}, &ConversionRefused{Problems: []error{errors.New("rewritten inputs decode to a different spec")}}
	}
	return Conversion{YAML: converted, Notes: []string{path + ": shared_inputs and model_snapshots entries moved into inputs (model repo -> hub); the job reads them through the same variables and submits with the same identity"}}, nil
}

func decodeEither(adapter bool, before, after []byte) (any, any, error) {
	if adapter {
		a, err := DecodeAdapter(before)
		if err != nil {
			return nil, nil, err
		}
		b, err := DecodeAdapter(after)
		return a, b, err
	}
	read := func(data []byte) (myce.Spec, error) {
		var s myce.Spec
		err := decodeAuthored(data, &s, "expected one YAML job", func(n *yaml.Node) error {
			_, err := myce.LowerAuthoredInputs(n)
			return err
		})
		if err == nil {
			_, err = s.FoldAdvanced()
		}
		return s, err
	}
	a, err := read(before)
	if err != nil {
		return nil, nil, err
	}
	b, err := read(after)
	return a, b, err
}
