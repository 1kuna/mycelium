package myce

import (
	"fmt"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// One authored `inputs` map (single-path item 6, MY-69). A string value is a
// local file that is uploaded and copied into the work folder at that path.
// An object value is data read in place, and it names exactly one source:
// `local` (uploaded from the project), `nas`, `hub`, or none when the bytes
// are already in the file store. Until the wire format collapses, object
// entries lower onto the wire's shared_inputs and model_snapshots, so
// submission identity and every worker version see what they did before.

// RetiredInputSpellings are the authored fields that inputs replaces. They
// are accepted for one release; `myce adapter convert --inputs` rewrites them.
var RetiredInputSpellings = []string{"shared_inputs", "model_snapshots"}

var (
	hubInputKeys    = []string{"hub", "revision", "files"}
	sharedInputKeys = []string{"local", "nas", "sha256", "size_bytes", "archive", "unpacked_bytes", "manifest_file", "manifest"}
)

// LowerAuthoredInputs rewrites one authored spec mapping in place: object
// entries in inputs move onto shared_inputs or model_snapshots. It returns
// the retired spellings the author used, in a fixed order.
func LowerAuthoredInputs(spec *yaml.Node) ([]string, error) {
	spec = yamlTarget(spec)
	if spec == nil || spec.Kind != yaml.MappingNode {
		return nil, nil // The strict decoder reports the real shape error.
	}
	if err := mergedInputs(spec); err != nil {
		return nil, err
	}
	var retired []string
	for _, name := range RetiredInputSpellings {
		if yamlKey(spec, name) >= 0 {
			retired = append(retired, name)
		}
	}
	at := yamlKey(spec, "inputs")
	if at < 0 {
		return retired, nil
	}
	inputs := yamlTarget(spec.Content[at+1])
	if inputs == nil || inputs.Kind != yaml.MappingNode {
		return retired, nil
	}
	kept := inputs.Content[:0:0]
	for i := 0; i+1 < len(inputs.Content); i += 2 {
		key, value := inputs.Content[i], yamlTarget(inputs.Content[i+1])
		if value == nil || value.Kind != yaml.MappingNode {
			kept = append(kept, key, inputs.Content[i+1])
			continue
		}
		name := key.Value
		if !inputBindingName(name) {
			return nil, fmt.Errorf("inputs.%s: data read in place needs a name of letters, digits and underscores (the job reads it through $MYCE_INPUT_NAME); a file copied into the work folder takes a plain path value", name)
		}
		field, keys := "shared_inputs", sharedInputKeys
		if yamlKey(value, "hub") >= 0 {
			field, keys = "model_snapshots", hubInputKeys
		}
		for k := 0; k+1 < len(value.Content); k += 2 {
			if !slices.Contains(keys, value.Content[k].Value) {
				return nil, fmt.Errorf("inputs.%s: unknown field %q; an entry takes %s", name, value.Content[k].Value, strings.Join(keys, ", "))
			}
		}
		entry := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Style: value.Style, Content: slices.Clone(value.Content)}
		if field == "model_snapshots" {
			hub := yamlKey(entry, "hub")
			entry.Content[hub] = &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "repo"}
		}
		target := yamlMapping(spec, field)
		if yamlKey(target, name) >= 0 {
			return nil, fmt.Errorf("inputs.%s is also declared in %s; declare it once, in inputs", name, field)
		}
		target.Content = append(target.Content, key, entry)
	}
	if len(kept) == 0 {
		spec.Content = slices.Delete(spec.Content, at, at+2)
	} else {
		spec.Content[at+1] = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Style: inputs.Style, Content: kept}
	}
	return retired, nil
}

// RaiseRetiredInputs is the converter's rewrite: shared_inputs and
// model_snapshots entries move into inputs, in place, keeping comments.
// Lowering the result gives back the original spec exactly.
func RaiseRetiredInputs(spec *yaml.Node) (bool, error) {
	spec = yamlTarget(spec)
	if spec == nil || spec.Kind != yaml.MappingNode {
		return false, nil
	}
	changed := false
	for _, field := range RetiredInputSpellings {
		at := yamlKey(spec, field)
		if at < 0 {
			continue
		}
		old := yamlTarget(spec.Content[at+1])
		if old == nil || old.Kind != yaml.MappingNode {
			return false, fmt.Errorf("%s must be a mapping", field)
		}
		inputs := yamlMapping(spec, "inputs")
		inputs.Style = 0 // Block style: data entries are long.
		comment := spec.Content[at].HeadComment
		for i := 0; i+1 < len(old.Content); i += 2 {
			key, value := old.Content[i], yamlTarget(old.Content[i+1])
			if comment != "" {
				// Keep the removed field's comment above its first entry.
				moved := *key
				moved.HeadComment = strings.TrimSpace(comment + "\n" + key.HeadComment)
				key, comment = &moved, ""
			}
			if value == nil || value.Kind != yaml.MappingNode {
				return false, fmt.Errorf("%s.%s must be a mapping", field, key.Value)
			}
			if yamlKey(inputs, key.Value) >= 0 {
				return false, fmt.Errorf("%s.%s collides with inputs.%s; rename one before converting", field, key.Value, key.Value)
			}
			entry := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Style: value.Style, Content: slices.Clone(value.Content)}
			if field == "model_snapshots" {
				if repo := yamlKey(entry, "repo"); repo >= 0 {
					label := *entry.Content[repo]
					label.Value = "hub"
					entry.Content[repo] = &label
				}
			}
			inputs.Content = append(inputs.Content, key, entry)
		}
		spec.Content = slices.Delete(spec.Content, at, at+2)
		changed = true
	}
	return changed, nil
}

func inputBindingName(name string) bool {
	return name != "" && strings.Trim(name, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_") == ""
}

func yamlTarget(n *yaml.Node) *yaml.Node {
	for n != nil && n.Kind == yaml.AliasNode {
		n = n.Alias
	}
	if n != nil && n.Kind == yaml.DocumentNode && len(n.Content) == 1 {
		return yamlTarget(n.Content[0])
	}
	return n
}

func yamlKey(n *yaml.Node, key string) int {
	for i := 0; n != nil && i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			return i
		}
	}
	return -1
}

// yamlMapping returns a private copy of the mapping under key, creating it
// when absent. Copying keeps an anchor that other entries alias unchanged.
func yamlMapping(spec *yaml.Node, key string) *yaml.Node {
	value := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	at := yamlKey(spec, key)
	if at < 0 {
		spec.Content = append(spec.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, value)
		return value
	}
	if old := yamlTarget(spec.Content[at+1]); old != nil && old.Kind == yaml.MappingNode {
		value.Style, value.Content = old.Style, slices.Clone(old.Content)
	}
	spec.Content[at+1] = value
	return value
}

// mergedInputs refuses object inputs that arrive through a YAML merge key:
// lowering rewrites only the spec's own keys, and a silent half-lowering
// would decode differently from what the author wrote.
func mergedInputs(spec *yaml.Node) error {
	at := yamlKey(spec, "<<")
	if at < 0 {
		return nil
	}
	sources := []*yaml.Node{spec.Content[at+1]}
	if merged := yamlTarget(spec.Content[at+1]); merged != nil && merged.Kind == yaml.SequenceNode {
		sources = merged.Content
	}
	for _, source := range sources {
		source = yamlTarget(source)
		key := yamlKey(source, "inputs")
		if key < 0 {
			continue
		}
		inputs := yamlTarget(source.Content[key+1])
		if inputs == nil || inputs.Kind != yaml.MappingNode {
			continue
		}
		for i := 1; i < len(inputs.Content); i += 2 {
			if value := yamlTarget(inputs.Content[i]); value != nil && value.Kind == yaml.MappingNode {
				return fmt.Errorf("inputs.%s arrives through a YAML merge key; declare data inputs on the spec itself", inputs.Content[i-1].Value)
			}
		}
	}
	return nil
}
