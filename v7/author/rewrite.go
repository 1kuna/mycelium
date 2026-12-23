package author

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// This file is for the one-night switch to placement, inputs and priority.
// Authoring refuses each field they replaced and names its replacement, and
// `myce spec rewrite` makes the change. Delete the command once every
// project's files have switched.

// refuseReplaced lists each replaced field in a document with what to write
// instead.
func refuseReplaced(data []byte) error {
	_, changes, err := Rewrite(data)
	if err != nil {
		return err
	}
	if len(changes) == 0 {
		return nil
	}
	return errors.New("this file uses replaced fields; run myce spec rewrite FILE, or change:\n  " + strings.Join(changes, "\n  "))
}

// Rewrite replaces the fields the queue no longer accepts from people. It
// re-encodes only the fields it changes, so the rest keeps its layout and
// comments, and returns one line per change.
func Rewrite(data []byte) ([]byte, []string, error) {
	var doc yaml.Node
	d := yaml.NewDecoder(bytes.NewReader(data))
	if d.Decode(&doc) != nil || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return data, nil, nil // the strict decoder explains it
	}
	if d.Decode(new(yaml.Node)) != io.EOF {
		return data, nil, errOneDocument
	}
	r := &rewriter{seen: map[*yaml.Node]bool{}}
	top := doc.Content[0]
	if entries := deref(child(top, "entries")); entries != nil && entries.Kind == yaml.MappingNode {
		for i := 0; i < len(entries.Content); i += 2 {
			r.job(entries.Content[i+1], "entries."+entries.Content[i].Value+": ")
		}
	} else {
		r.job(top, "")
	}
	if err := errors.Join(r.errs...); err != nil {
		return data, nil, err
	}
	if len(r.changes) == 0 {
		return data, nil, nil
	}
	out, ok := r.splice(data)
	if !ok {
		// A job in flow style shares its lines, so re-encode the document.
		for _, e := range r.edits {
			e.job.Content = slices.Concat(e.pairs...)
		}
		unfold(&doc)
		out = encode(&doc)
	}
	if err := yaml.Unmarshal(out, new(any)); err != nil {
		return data, nil, fmt.Errorf("cannot rewrite this file automatically: %w", err)
	}
	return out, r.changes, nil
}

type rewriter struct {
	seen    map[*yaml.Node]bool
	edits   []edit
	changes []string
	errs    []error
}

// edit replaces each original pair of a job with zero or more pairs.
type edit struct {
	job   *yaml.Node
	pairs [][]*yaml.Node
}

// field is a value as one job sees it. A value from a merge or an alias
// belongs to another job, which declares its anchors.
type field struct {
	node *yaml.Node
	own  bool
}

func (f field) take() *yaml.Node { return clone(f.node, f.own) }

type lookup func(key string) field

// noteFunc records a replacement in the job that wrote the old field.
type noteFunc func(own bool, old, replacement string)

func (r *rewriter) job(n *yaml.Node, where string) {
	m := deref(n)
	if m == nil || m.Kind != yaml.MappingNode || r.seen[m] {
		return
	}
	r.seen[m] = true
	if stages := deref(child(deref(child(m, "pipeline")), "stages")); stages != nil {
		for i, stage := range stages.Content {
			r.job(child(deref(stage), "job"), fmt.Sprintf("%spipeline.stages[%d].job: ", where, i))
		}
	}
	all := func(key string) field { return find(m, key, true) }
	inherited := func(key string) field { return find(m, key, false) }
	before := len(r.changes)
	note := func(own bool, old, replacement string) {
		if own {
			r.changes = append(r.changes, where+old+" is now "+replacement)
		}
	}
	silent := func(bool, string, string) {}
	fail := func(err error) {
		if err != nil {
			r.errs = append(r.errs, errors.New(where+err.Error()))
		}
	}
	placement, err := placementOf(all, note)
	fail(err)
	inputs, err := inputsOf(all, note)
	fail(err)
	basePlacement, _ := placementOf(inherited, silent)
	baseInputs, _ := inputsOf(inherited, silent)

	added := map[string]*yaml.Node{}
	// Without an own field, the job inherits what its merge base will say.
	for _, f := range []struct {
		name       string
		want, base *yaml.Node
	}{{"placement", placement, basePlacement}, {"inputs", inputs, baseInputs}} {
		current := f.base
		if own := all(f.name); own.own {
			current = own.node
		}
		if !sameValue(f.want, current) {
			added[f.name] = orEmpty(f.want)
		}
	}
	replacing := map[string]bool{"placement": added["placement"] != nil, "inputs": added["inputs"] != nil}
	if f := all("job_priority"); f.own {
		added["priority"] = f.take()
		note(true, "job_priority", "priority: "+f.node.Value)
	}
	if f := all("priority"); f.own && slices.Contains([]string{"production", "deadline", "experiment"}, deref(f.node).Value) {
		note(true, "priority: "+deref(f.node).Value, "class: "+deref(f.node).Value)
		if !all("class").own {
			added["class"] = f.take()
		}
	} else if f.own {
		delete(added, "priority")
	}
	if f := all("require_target"); f.own {
		r.changes = append(r.changes, where+"require_target has no replacement; delete it, because the queue always refuses a job no machine can run")
	} else if f := find(deref(all("advanced").node), "require_target", true); f.own {
		r.changes = append(r.changes, where+"advanced.require_target has no replacement; delete it, because the queue always refuses a job no machine can run")
	}
	if len(r.changes) == before && len(added) == 0 {
		return
	}

	e := edit{job: m}
	emit := func(name string) (out []*yaml.Node) {
		if v := added[name]; v != nil {
			out = []*yaml.Node{text(name), v}
			delete(added, name)
		}
		return out
	}
	for i := 0; i < len(m.Content); i += 2 {
		key, value := m.Content[i], m.Content[i+1]
		pair := []*yaml.Node{key, value}
		switch key.Value {
		case "placement", "inputs":
			if replacing[key.Value] {
				pair = emit(key.Value)
			}
		case "targets", "allowed_machines", "excluded_machines":
			pair = emit("placement")
		case "files", "shared_inputs", "model_snapshots":
			pair = emit("inputs")
		case "job_priority":
			pair = emit("priority")
		case "priority":
			if slices.Contains([]string{"production", "deadline", "experiment"}, deref(value).Value) {
				pair = emit("class")
			}
		case "require_target":
			pair = nil
		case "advanced":
			pair = without(key, value, "pin", "allowed_machines", "excluded_machines", "require_target", "requirement_reasons")
			if len(pair) == 0 || pair[1] != value {
				pair = append(pair, emit("placement")...)
			}
		case "requirement_reasons":
			pair = withoutReasons(key, value)
			if len(pair) == 0 || pair[1] != value {
				pair = append(pair, emit("placement")...)
			}
		case "needs":
			if device := devicesOf(field{value, true}); len(device) > 0 {
				pair = append(withoutDevices(key, value), emit("placement")...)
			}
		}
		if switched := key.Value == "advanced" || key.Value == "requirement_reasons" || key.Value == "needs"; switched &&
			(len(pair) == 0 || pair[0] != key) && inherited(key.Value).node != nil {
			// Dropping an emptied section would uncover the merge base's.
			pair = append([]*yaml.Node{key, orEmpty(nil)}, pair...)
		}
		e.pairs = append(e.pairs, pair)
	}
	last := len(e.pairs) - 1
	for _, name := range []string{"class", "priority", "inputs", "placement"} {
		e.pairs[last] = append(slices.Clone(e.pairs[last]), emit(name)...)
	}
	r.edits = append(r.edits, e)
}

// reasonFields maps every requirement_reasons key that explained placement.
var reasonFields = map[string]string{"host": "machines", "allowed_machines": "machines", "excluded_machines": "exclude_machines",
	"device": "device", "needs.gpu.devices": "device", "target": "targets", "targets": "targets"}

func placementOf(get lookup, note noteFunc) (*yaml.Node, error) {
	out := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	reasons := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	if f := get("placement"); f.node != nil {
		out = clone(deref(f.node), f.own)
		if existing := child(out, "reasons"); existing != nil {
			reasons = existing
		}
	}
	var errs []error
	set := func(own bool, m *yaml.Node, name string, value *yaml.Node, old, path string) {
		if child(m, name) != nil {
			errs = append(errs, fmt.Errorf("%s and another field both set %s; keep one before rewriting", old, path))
			return
		}
		m.Content = append(m.Content, text(name), value)
		note(own, old, path+": "+flow(value))
	}
	advanced := func(key string) field {
		a := get("advanced")
		f := find(deref(a.node), key, true)
		f.own = f.own && a.own && a.node.Kind != yaml.AliasNode
		return f
	}
	if f := get("targets"); !empty(f.node) {
		set(f.own, out, "targets", f.take(), "targets", "placement.targets")
	}
	for _, name := range [][2]string{{"allowed_machines", "machines"}, {"excluded_machines", "exclude_machines"}} {
		flat, nested := get(name[0]), advanced(name[0])
		switch {
		case !empty(flat.node):
			set(flat.own, out, name[1], flat.take(), name[0], "placement."+name[1])
		case !empty(nested.node):
			set(nested.own, out, name[1], nested.take(), "advanced."+name[0], "placement."+name[1])
			if nested.own {
				keepComment(out, get("advanced").node, nested.node)
			}
		}
	}
	switch devices := devicesOf(get("needs")); {
	case len(devices) > 1:
		errs = append(errs, errors.New("needs.gpu.devices lists several devices, which the queue refuses; keep one"))
	case len(devices) == 1:
		set(get("needs").own, out, "device", clone(devices[0], false), "needs.gpu.devices", "placement.device")
	}
	for _, place := range []struct {
		name string
		field
	}{{"requirement_reasons", get("requirement_reasons")}, {"advanced.requirement_reasons", advanced("requirement_reasons")}} {
		for key, value := range pairs(place.node) {
			if to := reasonFields[key]; to != "" {
				set(place.own, reasons, to, clone(value, place.own), place.name+"."+key, "placement.reasons."+to)
				if place.own {
					keepComment(reasons, place.node, value)
				}
			}
		}
	}
	if pin := deref(advanced("pin").node); !empty(pin) {
		reason := child(pin, "reason")
		for _, k := range [][2]string{{"host", "machines"}, {"device", "device"}, {"target", "targets"}} {
			value := child(pin, k[0])
			if empty(value) {
				continue
			}
			moved := clone(value, false)
			switch k[0] {
			case "host":
				moved = &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq", Style: yaml.FlowStyle, Content: []*yaml.Node{moved}}
			case "target":
				target := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Style: yaml.FlowStyle}
				parts := append(strings.Split(moved.Value, "/"), "", "")
				for i, name := range []string{"os", "arch", "platform"} {
					target.Content = append(target.Content, text(name), text(parts[i]))
				}
				moved = &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq", Content: []*yaml.Node{target}}
			}
			set(advanced("pin").own, out, k[1], moved, "advanced.pin."+k[0], "placement."+k[1])
			if reason != nil {
				set(advanced("pin").own, reasons, k[1], clone(reason, false), "advanced.pin.reason", "placement.reasons."+k[1])
			}
		}
	}
	if len(reasons.Content) > 0 && child(out, "reasons") == nil {
		out.Content = append(out.Content, text("reasons"), reasons)
	}
	if len(out.Content) == 0 {
		out = nil
	}
	return out, errors.Join(errs...)
}

// inputsOf joins the four input maps. Anchored and aliased maps stay
// references, as merges.
func inputsOf(get lookup, note noteFunc) (*yaml.Node, error) {
	type source struct {
		name string
		field
	}
	var sources []source
	for _, name := range []string{"inputs", "files", "shared_inputs", "model_snapshots"} {
		if f := get(name); !empty(f.node) {
			sources = append(sources, source{name, f})
		}
	}
	if len(sources) == 0 {
		return nil, nil
	}
	if len(sources) == 1 && sources[0].name == "inputs" {
		return sources[0].take(), nil
	}
	seen := map[string]bool{}
	var merged []*yaml.Node
	out := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	for _, s := range sources {
		value := s.take()
		for key, item := range pairs(s.node) {
			if seen[key] {
				return nil, fmt.Errorf("%s.%s has the same name as another input; rename one, and its use in the command, before rewriting", s.name, key)
			}
			seen[key] = true
			if s.name == "inputs" {
				continue
			}
			// An uploaded file has no other sign that it is shared.
			bare := s.name == "shared_inputs"
			for name := range pairs(item) {
				bare = bare && (name == "sha256" || name == "size_bytes" || name == "shared")
			}
			extra := ""
			if bare {
				extra = " with shared: true"
				if own := child(value, key); value.Kind == yaml.MappingNode && own != nil {
					if own.Kind == yaml.AliasNode {
						*own = yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Content: []*yaml.Node{mergeKey(), clone(own, true)}}
					}
					if child(own, "shared") == nil {
						own.Content = append(own.Content, text("shared"), &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: "true"})
					}
				}
			}
			note(s.own, s.name+"."+key, "inputs."+key+", same fields"+extra)
		}
		if len(sources) == 1 {
			return value, nil
		}
		if value.Kind == yaml.AliasNode || value.Anchor != "" {
			merged = append(merged, value)
			continue
		}
		for i := 0; i < len(value.Content); i += 2 {
			if value.Content[i].Value != "<<" {
				out.Content = append(out.Content, value.Content[i], value.Content[i+1])
			} else if from := value.Content[i+1]; from.Kind == yaml.SequenceNode {
				merged = append(merged, from.Content...)
			} else {
				merged = append(merged, from)
			}
		}
	}
	if len(merged) == 1 {
		out.Content = append([]*yaml.Node{mergeKey(), merged[0]}, out.Content...)
	} else if len(merged) > 1 {
		out.Content = append([]*yaml.Node{mergeKey(), {Kind: yaml.SequenceNode, Tag: "!!seq", Style: yaml.FlowStyle, Content: merged}}, out.Content...)
	}
	return out, nil
}

// keepComment moves the comment above a nested field with its value. A
// top-level field's comment stays on its own line.
func keepComment(to, from, value *yaml.Node) {
	i, last := slices.Index(from.Content, value), len(to.Content)-2
	if i > 0 && last >= 0 {
		to.Content[last].HeadComment = from.Content[i-1].HeadComment
	}
}

func devicesOf(needs field) []*yaml.Node {
	if list := deref(find(deref(find(deref(needs.node), "gpu", true).node), "devices", true).node); list != nil {
		return list.Content
	}
	return nil
}

// without drops keys from a section, and the section once nothing is left.
func without(key, value *yaml.Node, names ...string) (out []*yaml.Node) {
	if value.Kind != yaml.MappingNode {
		return []*yaml.Node{key, value} // an alias follows the job that declares it
	}
	v := clone(value, true)
	v.Content = nil
	changed := false
	defer func() {
		if !changed {
			out = []*yaml.Node{key, value}
		}
	}()
	for i := 0; i < len(value.Content); i += 2 {
		k, item := value.Content[i], value.Content[i+1]
		switch {
		case k.Value == "requirement_reasons" && slices.Contains(names, k.Value):
			left := withoutReasons(k, item)
			changed = changed || len(left) == 0 || left[1] != item
			if len(left) == 0 && find(value, k.Value, false).node != nil {
				left = []*yaml.Node{k, orEmpty(nil)} // keep covering the merge base's
			}
			v.Content = append(v.Content, left...)
		case !slices.Contains(names, k.Value):
			v.Content = append(v.Content, k, item)
		default:
			changed = true
		}
	}
	if len(v.Content) == 0 && v.Anchor == "" {
		return nil
	}
	return []*yaml.Node{key, v}
}

func withoutReasons(key, value *yaml.Node) []*yaml.Node {
	return without(key, value, "host", "allowed_machines", "excluded_machines", "device", "needs.gpu.devices", "target", "targets")
}

func withoutDevices(key, value *yaml.Node) []*yaml.Node {
	needs := deref(value)
	v := clone(needs, value == needs)
	v.Content = nil
	for i := 0; i < len(needs.Content); i += 2 {
		k, item := needs.Content[i], needs.Content[i+1]
		if k.Value == "gpu" {
			v.Content = append(v.Content, without(k, clone(deref(item), item.Kind != yaml.AliasNode), "devices")...)
			continue
		}
		v.Content = append(v.Content, k, item)
	}
	if len(v.Content) == 0 && v.Anchor == "" {
		return nil
	}
	return []*yaml.Node{key, v}
}

// splice replaces the lines of each changed field and leaves every other
// line alone.
func (r *rewriter) splice(data []byte) ([]byte, bool) {
	lines := strings.SplitAfter(string(data), "\n")
	indent := func(line string) int { return len(line) - len(strings.TrimLeft(line, " ")) }
	replaced, removed := map[int]string{}, map[int]bool{}
	for _, e := range r.edits {
		if e.job.Style&yaml.FlowStyle != 0 {
			return nil, false
		}
		for i, pair := range e.pairs {
			key, value := e.job.Content[2*i], e.job.Content[2*i+1]
			kept := len(pair) >= 2 && pair[0] == key && pair[1] == value
			if kept && len(pair) == 2 {
				continue
			}
			first, column := key.Line-1, key.Column-1
			if strings.TrimSpace(lines[first][:min(column, len(lines[first]))]) != "" {
				return nil, false
			}
			end := first + 1
			for j := end; j < len(lines); j++ {
				line := strings.TrimSpace(lines[j])
				if line == "" {
					continue
				}
				in := indent(lines[j])
				if in < column || in == column && !strings.HasPrefix(line, "}") && !strings.HasPrefix(line, "]") &&
					!(strings.HasPrefix(line, "-") && value.Kind == yaml.SequenceNode) {
					break
				}
				end = j + 1
			}
			var b strings.Builder
			if kept {
				b.WriteString(strings.TrimRight(strings.Join(lines[first:end], ""), "\n") + "\n")
				pair = pair[2:]
			}
			for ; len(pair) > 0; pair = pair[2:] {
				name := text(pair[0].Value)
				block := encode(&yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Content: []*yaml.Node{name, pair[1]}})
				for line := range strings.Lines(string(block)) {
					if strings.TrimSpace(line) != "" {
						line = strings.Repeat(" ", column) + line
					}
					b.WriteString(line)
				}
			}
			replaced[first] = b.String()
			for j := first; j < end; j++ {
				removed[j] = true
			}
		}
	}
	var out strings.Builder
	for i, line := range lines {
		out.WriteString(replaced[i])
		if !removed[i] {
			out.WriteString(line)
		}
	}
	return []byte(out.String()), true
}

// unfold keeps a multi-line flow document, such as JSON, on several lines.
func unfold(n *yaml.Node) {
	for _, item := range n.Content {
		if item.Line > n.Line {
			n.Style &^= yaml.FlowStyle
		}
		unfold(item)
	}
}

func encode(n *yaml.Node) []byte {
	var b bytes.Buffer
	e := yaml.NewEncoder(&b)
	e.SetIndent(2)
	if err := e.Encode(n); err != nil {
		panic(err) // the nodes came from a parsed document
	}
	return bytes.ReplaceAll(b.Bytes(), []byte("!!merge <<:"), []byte("<<:"))
}

func deref(n *yaml.Node) *yaml.Node {
	for n != nil && n.Kind == yaml.AliasNode {
		n = n.Alias
	}
	return n
}

// find reads a key as YAML does: the mapping's own, then its merges'.
func find(m *yaml.Node, key string, own bool) field {
	if m == nil || m.Kind != yaml.MappingNode {
		return field{}
	}
	if v := child(m, key); own && v != nil {
		return field{v, true}
	}
	for i := 0; i < len(m.Content); i += 2 {
		if m.Content[i].Value != "<<" {
			continue
		}
		from := deref(m.Content[i+1])
		bases := []*yaml.Node{from}
		if from.Kind == yaml.SequenceNode {
			bases = from.Content
		}
		for _, base := range bases {
			if f := find(deref(base), key, true); f.node != nil {
				return field{f.node, false}
			}
		}
	}
	return field{}
}

// pairs yields a mapping's keys and values with merges applied.
func pairs(n *yaml.Node) func(func(string, *yaml.Node) bool) {
	return func(yield func(string, *yaml.Node) bool) {
		seen := map[string]bool{}
		var walk func(*yaml.Node) bool
		walk = func(n *yaml.Node) bool {
			n = deref(n)
			if n == nil {
				return true
			}
			if n.Kind == yaml.SequenceNode {
				return !slices.ContainsFunc(n.Content, func(item *yaml.Node) bool { return !walk(item) })
			}
			if n.Kind != yaml.MappingNode {
				return true
			}
			for i := 0; i < len(n.Content); i += 2 {
				if key := n.Content[i].Value; key != "<<" && !seen[key] {
					seen[key] = true
					if !yield(key, n.Content[i+1]) {
						return false
					}
				}
			}
			for i := 0; i < len(n.Content); i += 2 {
				if n.Content[i].Value == "<<" && !walk(n.Content[i+1]) {
					return false
				}
			}
			return true
		}
		walk(n)
	}
}

// clone copies a value. Only the job that owns an anchor may declare it.
func clone(n *yaml.Node, anchors bool) *yaml.Node {
	if n == nil {
		return nil
	}
	c := *n
	if !anchors {
		c.Anchor = ""
	}
	c.Content = nil
	for _, item := range n.Content {
		c.Content = append(c.Content, clone(item, anchors))
	}
	return &c
}

func empty(n *yaml.Node) bool {
	n = deref(n)
	return n == nil || n.Tag == "!!null" || n.Kind == yaml.ScalarNode && n.Value == "" || n.Kind != yaml.ScalarNode && len(n.Content) == 0
}

func orEmpty(n *yaml.Node) *yaml.Node {
	if n == nil {
		n = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Style: yaml.FlowStyle}
	}
	return n
}

func text(s string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: s}
}

func mergeKey() *yaml.Node { return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!merge", Value: "<<"} }

func decoded(n *yaml.Node) any {
	var v any
	if !empty(n) {
		_ = n.Decode(&v)
	}
	return v
}

func sameValue(a, b *yaml.Node) bool { return reflect.DeepEqual(decoded(a), decoded(b)) }

// flow prints a value on one line, which YAML reads back unchanged.
func flow(n *yaml.Node) string {
	b, err := json.Marshal(decoded(n))
	if err != nil {
		return "(same value)"
	}
	return string(b)
}
