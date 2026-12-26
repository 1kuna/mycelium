package author

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path"
	"regexp"
	"strings"
)

// Only the already exported archive is readable here. Explicit inputs can
// satisfy an entry path but discovery never opens them to infer dependencies.
type scriptTree struct {
	archive    io.ReaderAt
	index      map[string]scriptRange
	files      map[string]bool
	inputs     map[string]string
	imports    map[string]bool
	mains      map[string]string
	remaining  int64  // shared by scripts and manifests, including Node preloads
	pythonRoot string // empty for isolated or safe-path mode
}

type scriptRange struct{ offset, size int64 }

func (r scriptRange) read(f io.ReaderAt, size int64) ([]byte, error) {
	data := make([]byte, size)
	_, err := f.ReadAt(data, r.offset)
	return data, err
}

func (t *scriptTree) present(file string) bool {
	_, staged := t.inputs[file]
	return staged || t.files[file]
}

// Skip comments and quoted examples in the same pass as literal reads.
// Only the file arguments have capture groups. No hint changes the job.
const (
	quoted      = `"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'`
	fileLiteral = `[ \t]*\([ \t]*['"]([^'"\\\r\n]+)['"][ \t]*`
)

var pythonReads = regexp.MustCompile(`(?s)#[^\n]*|""".*?(?:"""|\z)|'''.*?(?:'''|\z)|` + quoted +
	`|\bPath` + fileLiteral + `\)\.read_(?:bytes|text)[ \t]*\(` +
	`|(?:^|[^.\w])open` + fileLiteral + `(?:\)|,[ \t]*(?:(?:mode[ \t]*=[ \t]*)?['"]r[bt]?['"][ \t]*[,)]|encoding[ \t]*=))`)
var nodeReads = regexp.MustCompile(`(?s)//[^\n]*|/\*.*?(?:\*/|\z)|` + "`(?:[^`\\\\]|\\\\.)*`" + `|` + quoted +
	`|\breadFile(?:Sync)?` + fileLiteral + `[,)]`)

func (t *scriptTree) checkReads(d *Discovery, name, source string, node bool) {
	reads := pythonReads
	if node {
		reads = nodeReads
	}
	line, last := 1, 0
	for {
		m := reads.FindStringSubmatchIndex(source)
		if m == nil {
			return
		}
		line += strings.Count(source[:m[1]], "\n")
		for i := 2; i < len(m) && line != last; i += 2 {
			if m[i] < 0 {
				continue
			}
			file := path.Clean(source[m[i]:m[i+1]])
			if !inputName(file) || credentialFile(file) || t.present(file) {
				continue
			}
			if len(d.Inferred.UnstagedReads) == 8 {
				d.Inferred.Partial = true
				return
			}
			// A read may be optional or generated. Show where to check it,
			// never the literal itself.
			d.Inferred.UnstagedReads = append(d.Inferred.UnstagedReads, fmt.Sprintf("%s:%d", name, line))
			last = line
		}
		source = source[m[1]:]
	}
}

// Read reachable literal imports in a deterministic order, sharing the
// entry script's inspection budget across the whole graph. A hint never
// changes the job, its key or which packages the lock installs.
func (t *scriptTree) scan(ctx context.Context, d *Discovery, entries []string, node bool) error {
	var pending []string
	seen := map[string]bool{}
	add := func(name string) {
		if _, ok := t.index[name]; !ok {
			if t.present(name) {
				d.Inferred.Partial = true // symlink or explicit input
			}
		} else if !seen[name] {
			seen[name] = true
			pending = append(pending, name)
		}
	}
	for _, name := range entries {
		add(name)
	}
	for len(pending) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := pending[0]
		pending = pending[1:]
		src := t.index[name]
		if t.remaining == 0 {
			d.Inferred.Partial = true
			break
		}
		data, err := src.read(t.archive, min(src.size, t.remaining))
		if err != nil {
			return err
		}
		if src.size > t.remaining {
			d.Inferred.Partial = true
		}
		t.remaining -= int64(len(data))
		d.Inferred.Network = d.Inferred.Network || bytes.Contains(data, []byte("https://")) || bytes.Contains(data, []byte("http://"))
		source := string(data)
		t.checkReads(d, name, source, node)
		if node {
			for _, m := range nodeImport.FindAllStringSubmatch(source, -1) {
				if !strings.HasPrefix(m[2], "./") && !strings.HasPrefix(m[2], "../") {
					nodeDependency(t.imports, m[2])
					continue
				}
				file := path.Join(path.Dir(name), m[2])
				if m[1] == "require" {
					// Only CommonJS tries extensions and directory indexes.
					file, err = t.nodeEntry(file)
					if err != nil {
						d.Inferred.Partial = true
						continue
					}
				}
				if !t.present(file) {
					d.Inferred.Partial = true
				} else if path.Ext(file) != ".json" && path.Ext(file) != ".node" {
					add(file)
				}
			}
		} else {
			t.pythonImports(name, source, add)
		}
	}
	return nil
}

func (t *scriptTree) pythonImports(name, source string, add func(string)) {
	root := t.pythonRoot
	// python -m and package imports execute parent initializers.
	for dir := path.Dir(name); root != "" && dir != "." && dir != root; dir = path.Dir(dir) {
		add(path.Join(dir, "__init__.py"))
	}
	module := func(base, mod string, report bool) string {
		if !pythonModule.MatchString(mod) {
			return ""
		}
		if report {
			t.imports[pythonName.FindString(mod)] = true
		}
		if base == "" {
			return "" // interpreter omitted the project search path
		}
		file := path.Join(base, strings.ReplaceAll(mod, ".", "/"))
		if init := path.Join(file, "__init__.py"); t.present(init) {
			add(init)
		} else if t.present(file + ".py") {
			add(file + ".py")
			return "" // plain module, not a package
		}
		return file
	}
	for _, m := range pythonImport.FindAllStringSubmatch(source, -1) {
		base, from := root, m[1]
		if strings.HasPrefix(from, ".") {
			base = path.Dir(name)
			from = from[1:]
			for strings.HasPrefix(from, ".") && base != root && base != "." {
				base, from = path.Dir(base), from[1:]
			}
			if root == "" || base == root || base == "." {
				continue
			}
		}
		if from != "" {
			base = module(base, from, from == m[1])
		}
		// "from pkg import child" can import a submodule. Only probe
		// names in the frozen tree, never report attributes as packages.
		for item := range strings.SplitSeq(m[2], ",") {
			if words := strings.Fields(strings.Trim(item, "() \t")); len(words) != 0 {
				module(base, words[0], m[1] == "")
			}
		}
	}
}
