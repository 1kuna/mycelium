package contract

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// Authored YAML decodes straight into Spec. These types also accept
// the shorthands people write; their JSON is always the full object.

var errPlatform = &APIError{Status: 400, Code: "job_platform_invalid", Message: "needs.platform takes cuda, xpu, metal, cpu, fake, any, {required: [...]} or {preferred: [...]}"}

// UnmarshalYAML accepts the shorthands with YAML's scalar coercions refused:
// a name, any, a list, or one of {required|preferred: [...]} and {any: true}.
func (p *Platform) UnmarshalYAML(n *yaml.Node) error {
	list := func(n *yaml.Node) ([]string, error) {
		if n.Kind != yaml.SequenceNode || len(n.Content) == 0 {
			return nil, errPlatform
		}
		var out []string
		for _, item := range n.Content {
			if item.Kind != yaml.ScalarNode || item.Tag != "!!str" || !slices.Contains(platforms, item.Value) {
				return nil, errPlatform
			}
			out = append(out, item.Value)
		}
		return out, nil
	}
	var v Platform
	var err error
	switch n.Kind {
	case yaml.ScalarNode:
		switch {
		case n.Tag == "!!null":
		case n.Tag != "!!str":
			return errPlatform
		case n.Value == "any":
			v.Any = true
		case slices.Contains(platforms, n.Value):
			v.Required = []string{n.Value}
		default:
			return errPlatform
		}
	case yaml.SequenceNode:
		v.Required, err = list(n)
	case yaml.MappingNode:
		if len(n.Content) == 0 {
			break
		}
		if len(n.Content) != 2 || n.Content[0].Tag != "!!str" {
			return errPlatform
		}
		item := n.Content[1]
		switch n.Content[0].Value {
		case "required":
			v.Required, err = list(item)
		case "preferred":
			v.Preferred, err = list(item)
		case "any":
			if item.Tag != "!!bool" || item.Value != "true" {
				return errPlatform
			}
			v.Any = true
		default:
			return errPlatform
		}
	default:
		return errPlatform
	}
	if err != nil {
		return err
	}
	*p = v
	return nil
}

// UnmarshalYAML accepts the GPU capability and optional device pin.
func (g *GPUSelection) UnmarshalYAML(n *yaml.Node) error {
	bad := &APIError{Status: 400, Code: "gpu_selector_invalid", Message: "needs.gpu takes a boolean shardable, an integer legacy count, and device IDs"}
	if n.Kind != yaml.MappingNode {
		return bad
	}
	var v GPUSelection
	seen := map[string]bool{}
	for i := 0; i < len(n.Content); i += 2 {
		key, item := n.Content[i].Value, n.Content[i+1]
		if seen[key] {
			return bad
		}
		seen[key] = true
		switch key {
		case "count":
			c, err := strconv.Atoi(item.Value)
			if item.Tag != "!!int" || err != nil {
				return bad
			}
			v.Count = &c
		case "shardable":
			if item.Tag != "!!bool" || item.Decode(&v.Shardable) != nil {
				return bad
			}
		case "devices":
			if item.Kind != yaml.SequenceNode {
				return bad
			}
			v.Devices = []string{}
			for _, id := range item.Content {
				if id.Tag != "!!str" {
					return bad
				}
				v.Devices = append(v.Devices, id.Value)
			}
		default:
			return bad
		}
	}
	*g = v
	return nil
}

// MarshalYAML quotes command arguments that begin with a line break, such as an
// inline script. yaml.v3 writes those as blocks that it can't read back.
func (r RunSpec) MarshalYAML() (any, error) {
	type plain RunSpec
	if !slices.ContainsFunc(r.Command, func(arg string) bool { return strings.HasPrefix(arg, "\n") }) {
		return plain(r), nil
	}
	command := r.Command
	r.Command = make([]string, len(command)) // placeholders keep the other fields as they are
	n := &yaml.Node{}
	if err := n.Encode(plain(r)); err != nil {
		return nil, err
	}
	for i := 0; i < len(n.Content); i += 2 {
		if n.Content[i].Value != "command" {
			continue
		}
		for j, arg := range command {
			n.Content[i+1].Content[j] = &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: arg, Style: yaml.DoubleQuotedStyle}
		}
	}
	return n, nil
}

// UnmarshalYAML takes a catalog name as a scalar, or the five fields.
func (e *Environment) UnmarshalYAML(n *yaml.Node) error {
	*e = Environment{}
	if n.Kind == yaml.ScalarNode {
		return n.Decode(&e.Name)
	}
	for i := 0; i < len(n.Content); i += 2 {
		if !slices.Contains([]string{"name", "lock_file", "backend", "python", "platforms"}, n.Content[i].Value) {
			return fmt.Errorf("unknown environment field %q", n.Content[i].Value)
		}
	}
	type plain Environment
	return n.Decode((*plain)(e))
}

// UnmarshalYAML takes a plain path or {path, format}.
func (k *KeepFile) UnmarshalYAML(n *yaml.Node) error {
	*k = KeepFile{}
	if n.Kind == yaml.ScalarNode {
		return n.Decode(&k.Path)
	}
	var fields map[string]yaml.Node
	if err := n.Decode(&fields); err != nil {
		return err
	}
	for field := range fields {
		if field != "path" && field != "format" {
			return fmt.Errorf("unknown keep_on_failure field %q", field)
		}
	}
	type plain KeepFile
	return n.Decode((*plain)(k))
}

// UnmarshalYAML keeps diagnostic reports as objects and names the report
// section in errors. Unlike keep_on_failure, reports accept no path shorthand.
func (d *Diagnostics) UnmarshalYAML(n *yaml.Node) error {
	var fields map[string]yaml.Node
	if err := n.Decode(&fields); err != nil {
		return err
	}
	for field := range fields {
		if field != "reports" {
			return fmt.Errorf("unknown diagnostics field %q", field)
		}
	}
	reports := fields["reports"]
	var entries []map[string]yaml.Node
	if err := reports.Decode(&entries); err != nil {
		return fmt.Errorf("diagnostics.reports: %w", err)
	}
	for _, report := range entries {
		for field := range report {
			if field != "path" && field != "format" {
				return fmt.Errorf("unknown diagnostics.reports field %q", field)
			}
		}
	}
	type plain Diagnostics
	return n.Decode((*plain)(d))
}
