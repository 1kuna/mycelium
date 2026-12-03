package myce

import (
	"errors"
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

// LowerAuthoredInputs rewrites one spec mapping of an ExpandYAML tree in
// place: object entries in inputs move onto shared_inputs or
// model_snapshots. It returns the retired spellings the author used.
func LowerAuthoredInputs(spec *yaml.Node) ([]string, error) {
	if spec == nil || spec.Kind != yaml.MappingNode {
		return nil, nil // The strict decoder reports the real shape error.
	}
	var retired []string
	for _, name := range RetiredInputSpellings {
		if yamlKey(spec, name) >= 0 {
			retired = append(retired, name)
		}
	}
	at := yamlKey(spec, "inputs")
	if at < 0 || spec.Content[at+1].Kind != yaml.MappingNode {
		return retired, nil
	}
	inputs := spec.Content[at+1]
	kept := inputs.Content[:0:0]
	for i := 0; i+1 < len(inputs.Content); i += 2 {
		key, value := inputs.Content[i], inputs.Content[i+1]
		if value.Kind != yaml.MappingNode {
			kept = append(kept, key, value)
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
		if field == "model_snapshots" {
			hub := yamlKey(value, "hub")
			value.Content[hub] = &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "repo"}
		}
		target, err := legacyInputMapping(spec, field)
		if err != nil {
			return nil, err
		}
		if yamlKey(target, name) >= 0 {
			return nil, fmt.Errorf("inputs.%s is also declared in %s; declare it once, in inputs", name, field)
		}
		target.Content = append(target.Content, key, value)
	}
	if len(kept) == 0 {
		spec.Content = slices.Delete(spec.Content, at, at+2)
	} else {
		inputs.Content = kept
	}
	return retired, nil
}

// legacyInputMapping returns the expanded mapping under field, creating it
// when absent or null. Any other shape is refused, as the strict decoder
// refused it before inputs could add entries.
func legacyInputMapping(spec *yaml.Node, field string) (*yaml.Node, error) {
	at := yamlKey(spec, field)
	if at < 0 {
		value := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		spec.Content = append(spec.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: field}, value)
		return value, nil
	}
	value := spec.Content[at+1]
	switch {
	case value.Kind == yaml.MappingNode:
		return value, nil
	case value.Kind == yaml.ScalarNode && value.ShortTag() == "!!null":
		spec.Content[at+1] = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		return spec.Content[at+1], nil
	}
	return nil, fmt.Errorf("line %d: %s must be a mapping", value.Line, field)
}

// ExpandYAML returns a copy of n with every alias replaced by a copy of its
// target and every merge key applied the way yaml.v3 decodes it: a
// mapping's own keys win, only its last << key counts, and among that key's
// sources the first to set a key wins. Decode the document with yaml.v3
// first; its duplicate-key and aliasing refusals then still apply.
func ExpandYAML(n *yaml.Node) (*yaml.Node, error) {
	if n.Kind == yaml.AliasNode {
		if n.Alias == nil {
			return nil, errors.New("unknown anchor")
		}
		return ExpandYAML(n.Alias)
	}
	out := *n
	out.Anchor, out.Content = "", nil
	if n.Kind != yaml.MappingNode {
		for _, child := range n.Content {
			copied, err := ExpandYAML(child)
			if err != nil {
				return nil, err
			}
			out.Content = append(out.Content, copied)
		}
		return &out, nil
	}
	var merge *yaml.Node
	set := map[[2]string]bool{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if mergeKey(n.Content[i]) {
			merge = n.Content[i+1]
			continue
		}
		key, err := ExpandYAML(n.Content[i])
		if err != nil {
			return nil, err
		}
		value, err := ExpandYAML(n.Content[i+1])
		if err != nil {
			return nil, err
		}
		set[[2]string{key.ShortTag(), key.Value}] = true
		out.Content = append(out.Content, key, value)
	}
	if merge == nil {
		return &out, nil
	}
	sources := []*yaml.Node{merge}
	if merge.Kind == yaml.SequenceNode {
		sources = merge.Content
	}
	for _, source := range sources {
		target := source
		if target.Kind == yaml.AliasNode && target.Alias != nil {
			target = target.Alias
		}
		if target.Kind != yaml.MappingNode {
			return nil, errors.New("map merge requires map or sequence of maps as the value")
		}
		expanded, err := ExpandYAML(target)
		if err != nil {
			return nil, err
		}
		for i := 0; i+1 < len(expanded.Content); i += 2 {
			id := [2]string{expanded.Content[i].ShortTag(), expanded.Content[i].Value}
			if !set[id] {
				set[id] = true
				out.Content = append(out.Content, expanded.Content[i], expanded.Content[i+1])
			}
		}
	}
	return &out, nil
}

func mergeKey(n *yaml.Node) bool {
	return n.Kind == yaml.ScalarNode && n.Value == "<<" && (n.Tag == "" || n.Tag == "!" || n.ShortTag() == "!!merge")
}

// RaiseRetiredInputs is the converter's rewrite of the author's own file:
// shared_inputs and model_snapshots entries move into inputs, keeping their
// comments, anchors and aliases. Anything it can't move without changing
// what other parts of the file share is refused with the reason.
func RaiseRetiredInputs(spec *yaml.Node) (bool, error) {
	if spec == nil || spec.Kind != yaml.MappingNode {
		return false, nil
	}
	changed := false
	for _, field := range RetiredInputSpellings {
		at := yamlKey(spec, field)
		if at < 0 {
			continue
		}
		label, old := spec.Content[at], spec.Content[at+1]
		if old.Kind == yaml.ScalarNode && old.ShortTag() == "!!null" {
			spec.Content = slices.Delete(spec.Content, at, at+2)
			changed = true
			continue
		}
		if old.Kind == yaml.AliasNode || old.Anchor != "" {
			return false, fmt.Errorf("line %d: %s is a YAML anchor or alias that other entries share; write it out in each entry before converting", label.Line, field)
		}
		if old.Kind != yaml.MappingNode {
			return false, fmt.Errorf("line %d: %s must be a mapping", label.Line, field)
		}
		at = yamlKey(spec, "inputs")
		var inputs *yaml.Node
		if at < 0 {
			inputs = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			spec.Content = append(spec.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "inputs"}, inputs)
		} else if inputs = spec.Content[at+1]; inputs.Kind == yaml.AliasNode || inputs.Anchor != "" {
			return false, fmt.Errorf("line %d: inputs is a YAML anchor or alias that other fields share; write it out before converting", spec.Content[at].Line)
		} else if inputs.Kind == yaml.ScalarNode && inputs.ShortTag() == "!!null" {
			inputs = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			spec.Content[at+1] = inputs
		} else if inputs.Kind != yaml.MappingNode {
			return false, fmt.Errorf("line %d: inputs must be a mapping", spec.Content[at].Line)
		}
		inputs.Style = 0 // Block style: data entries are long.
		comments := joinComments(label.HeadComment, label.LineComment, old.HeadComment, old.LineComment, old.FootComment, label.FootComment)
		if comments != "" && len(old.Content) == 0 {
			return false, fmt.Errorf("line %d: %s has comments but no entries; move or remove the comments before converting", label.Line, field)
		}
		for i := 0; i+1 < len(old.Content); i += 2 {
			key, value := old.Content[i], old.Content[i+1]
			if mergeKey(key) {
				return false, fmt.Errorf("line %d: %s uses a YAML merge key; write its entries out before converting", key.Line, field)
			}
			if yamlKey(inputs, key.Value) >= 0 {
				return false, fmt.Errorf("line %d: %s.%s collides with inputs.%s; rename one before converting", key.Line, field, key.Value, key.Value)
			}
			if field == "model_snapshots" {
				if value.Kind == yaml.AliasNode || value.Anchor != "" {
					return false, fmt.Errorf("line %d: model_snapshots.%s is a YAML anchor or alias; its repo field becomes hub, so write it out before converting", key.Line, key.Value)
				}
				if value.Kind != yaml.MappingNode {
					return false, fmt.Errorf("line %d: model_snapshots.%s must be a mapping", key.Line, key.Value)
				}
				if repo := yamlKey(value, "repo"); repo >= 0 {
					value.Content[repo].Value = "hub"
				}
			}
			if comments != "" {
				key.HeadComment = joinComments(comments, key.HeadComment)
				comments = ""
			}
			inputs.Content = append(inputs.Content, key, value)
		}
		at = yamlKey(spec, field)
		spec.Content = slices.Delete(spec.Content, at, at+2)
		changed = true
	}
	return changed, nil
}

func joinComments(comments ...string) string {
	var kept []string
	for _, c := range comments {
		if c = strings.TrimSpace(c); c != "" {
			kept = append(kept, c)
		}
	}
	return strings.Join(kept, "\n")
}

func inputBindingName(name string) bool {
	return name != "" && strings.Trim(name, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_") == ""
}

func yamlKey(n *yaml.Node, key string) int {
	for i := 0; n != nil && i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key && !mergeKey(n.Content[i]) {
			return i
		}
	}
	return -1
}
