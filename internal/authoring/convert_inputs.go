package authoring

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"

	"mycelium/internal/myce"

	"gopkg.in/yaml.v3"
)

// ConvertInputs plans the rewrite of a job spec's or adapter's shared_inputs
// and model_snapshots into inputs entries (single-path item 6). Comments,
// anchors and key order stay. The rewrite is refused unless both files
// decode to the same spec. ApplyInPlace writes it over the same file: the
// adapter being run is not part of its source payload, so its default key
// and job stay the same, while a converted copy elsewhere in the source
// tree would make the old file payload and start a second job.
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
	root := documentRoot(&document)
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
		return Conversion{YAML: data, original: data, Notes: []string{path + ": no shared_inputs or model_snapshots; nothing to rewrite"}}, nil
	}
	converted, err := yaml.Marshal(&document)
	if err != nil {
		return Conversion{}, err
	}
	before, err := decodeAuthoredFile(adapter, data)
	if err != nil {
		return Conversion{}, &ConversionRefused{Problems: []error{fmt.Errorf("%s does not decode: %w", path, err)}}
	}
	after, err := decodeAuthoredFile(adapter, converted)
	if err != nil {
		return Conversion{}, &ConversionRefused{Problems: []error{fmt.Errorf("rewritten inputs do not decode: %w", err)}}
	}
	if !reflect.DeepEqual(before, after) {
		return Conversion{}, &ConversionRefused{Problems: []error{errors.New("rewritten inputs decode to a different spec")}}
	}
	return Conversion{YAML: converted, original: data, Notes: []string{path + ": shared_inputs and model_snapshots entries moved into inputs (model repo -> hub); the job reads them through the same variables and submits with the same identity"}}, nil
}

// ApplyInPlace overwrites path with the planned rewrite. It first saves the
// previous bytes to a backup in the system temporary folder, outside the
// project's source tree, and refuses if path changed since it was planned.
func (plan Conversion) ApplyInPlace(path string) (string, error) {
	current, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	if !bytes.Equal(current, plan.original) {
		return "", errors.New(path + " changed since the conversion was planned; run it again")
	}
	if bytes.Equal(current, plan.YAML) {
		return "", nil
	}
	backup, err := os.CreateTemp(os.TempDir(), "myce-convert-*-"+filepath.Base(path))
	if err != nil {
		return "", err
	}
	_, err = backup.Write(current)
	if err = errors.Join(err, backup.Sync(), backup.Close()); err != nil {
		return "", fmt.Errorf("saving the previous version failed; %s is unchanged: %w", path, err)
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return backup.Name(), err
	}
	_, err = file.Write(plan.YAML)
	if err = errors.Join(err, file.Sync(), file.Close()); err != nil {
		return backup.Name(), fmt.Errorf("rewriting %s failed; restore it from %s: %w", path, backup.Name(), err)
	}
	return backup.Name(), nil
}

func decodeAuthoredFile(adapter bool, data []byte) (any, error) {
	if adapter {
		return DecodeAdapter(data)
	}
	var s myce.Spec
	err := decodeAuthored(data, &s, "expected one YAML job", func(n *yaml.Node) error {
		_, err := myce.LowerAuthoredInputs(documentRoot(n))
		return err
	})
	if err == nil {
		_, err = s.FoldAdvanced()
	}
	return s, err
}
