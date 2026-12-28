package author

import (
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/pelletier/go-toml/v2"
)

// version is major, minor and patch.
type version [3]int

// span is the versions from lo up to, but not including, hi.
type span struct{ lo, hi version }

var newest = version{1 << 30}

func (s span) has(v version) bool {
	return slices.Compare(v[:], s.lo[:]) >= 0 && slices.Compare(v[:], s.hi[:]) < 0
}

func (s span) and(o span) span {
	if slices.Compare(o.lo[:], s.lo[:]) > 0 {
		s.lo = o.lo
	}
	if slices.Compare(o.hi[:], s.hi[:]) < 0 {
		s.hi = o.hi
	}
	return s
}

// String is the span as a conda version spec.
func (s span) String() string {
	text := func(v version) string { return fmt.Sprintf("%d.%d.%d", v[0], v[1], v[2]) }
	if s.hi == newest {
		return ">=" + text(s.lo)
	}
	return ">=" + text(s.lo) + ",<" + text(s.hi)
}

// seriesOf is the releases compatible with v from v on. Go, Python and Rust
// change with the minor version, the others with the major one.
func seriesOf(pkg string, v version) span {
	if v[0] < 2 || pkg == "python" {
		return span{v, version{v[0], v[1] + 1}}
	}
	return span{v, version{v[0] + 1}}
}

var versionText = regexp.MustCompile(`^[v=]*(\d+)(?:\.(\d+))?(?:\.(\d+))?`)

// parseVersion also returns how many parts the text gives.
func parseVersion(text string) (v version, parts int) {
	m := versionText.FindStringSubmatch(text)
	for i := 1; i < len(m) && m[i] != ""; i++ {
		v[i-1], _ = strconv.Atoi(m[i])
		parts = i
	}
	return v, parts
}

// after is the first version past every one that starts with v's parts.
func after(v version, parts int) version {
	v[parts-1]++
	for i := parts; i < len(v); i++ {
		v[i] = 0
	}
	return v
}

var comparator = regexp.MustCompile(`(\^|~=|~|>=|<=|>|<|={1,3}|!=)?\s*v?(\d+(?:\.(?:\d+|[xX*]))*|[xX*])[^\s,<>=~^!]*`)
var hyphenRange = regexp.MustCompile(`(\d\S*)\s+-\s+(\d)`)

// parseRange reads an npm or Python version range, as its alternatives.
func parseRange(pkg, text string) []span {
	var out []span
	for _, part := range strings.Split(text, "||") {
		s, found := span{hi: newest}, false
		for _, m := range comparator.FindAllStringSubmatch(hyphenRange.ReplaceAllString(part, ">=$1 <=$2"), -1) {
			v, parts := parseVersion(m[2])
			if parts == 0 || m[1] == "!=" {
				found = found || parts == 0
				continue
			}
			found = true
			switch m[1] {
			case ">=":
				s = s.and(span{v, newest})
			case ">":
				s = s.and(span{after(v, parts), newest})
			case "<":
				s = s.and(span{hi: v})
			case "<=":
				s = s.and(span{hi: after(v, parts)})
			case "^":
				prefix := 1
				for prefix < parts && v[prefix-1] == 0 {
					prefix++
				}
				upper := after(v, prefix)
				clear(upper[prefix:])
				s = s.and(span{v, upper})
			case "~":
				s = s.and(span{v, after(v, min(parts, 2))})
			case "~=":
				s = s.and(span{v, after(v, max(parts-1, 1))})
			default:
				s = s.and(pinned(pkg, v, parts))
			}
		}
		if found {
			out = append(out, s)
		}
	}
	return out
}

// pinned is what a bare version asks for. The package channel lacks some
// patch releases, so a later one in the series will do.
func pinned(pkg string, v version, parts int) span {
	if parts < 3 {
		return span{v, after(v, parts)}
	}
	return seriesOf(pkg, v)
}

// request is the versions a project's own file asks for.
type request struct {
	file   string
	allow  []span
	exotic string // a named channel, such as nightly
}

func (r *request) String() string {
	var specs []string
	for _, s := range r.allow {
		specs = append(specs, s.String())
	}
	return cmp.Or(r.exotic, strings.Join(specs, " or "))
}

var goLine = regexp.MustCompile(`(?m)^(?:go[ \t]+|toolchain[ \t]+go)(\d+(?:\.\d+)*)`)

// versionFiles are where a project says which version of a tool it needs, in
// the order those tools read them. Each returns "" when it doesn't say.
var versionFiles = map[string][]struct {
	name string
	read func(data []byte) string
}{
	"nodejs": {{".node-version", firstLine}, {".nvmrc", firstLine}, {".tool-versions", toolVersions("nodejs")}, {"package.json", func(data []byte) string {
		var p struct {
			Volta, Engines struct{ Node string }
		}
		_ = json.Unmarshal(data, &p)
		return cmp.Or(p.Volta.Node, p.Engines.Node)
	}}},
	"python": {{".python-version", firstLine}, {".tool-versions", toolVersions("python")}, {"pyproject.toml", func(data []byte) string {
		var p struct {
			Project struct {
				Python string `toml:"requires-python"`
			}
		}
		_ = toml.Unmarshal(data, &p)
		return p.Project.Python
	}}},
	"rust": {{"rust-toolchain.toml", rustChannel}, {"rust-toolchain", rustChannel}, {".tool-versions", toolVersions("rust")}, {"Cargo.toml", func(data []byte) string {
		type pkg struct {
			Rust any `toml:"rust-version"` // or a table that takes it from the workspace
		}
		var p struct {
			Package   pkg
			Workspace struct{ Package pkg }
		}
		_ = toml.Unmarshal(data, &p)
		for _, v := range []any{p.Package.Rust, p.Workspace.Package.Rust} {
			if v, ok := v.(string); ok {
				return ">=" + v
			}
		}
		return ""
	}}},
}

func firstLine(data []byte) string {
	for _, line := range strings.Split(string(data), "\n") {
		if line, _, _ = strings.Cut(line, "#"); strings.TrimSpace(line) != "" {
			return strings.TrimSpace(line)
		}
	}
	return ""
}

func toolVersions(tool string) func([]byte) string {
	return func(data []byte) string {
		for _, line := range strings.Split(string(data), "\n") {
			if f := strings.Fields(line); len(f) > 1 && f[0] == tool {
				return f[1]
			}
		}
		return ""
	}
}

func rustChannel(data []byte) string {
	var t struct{ Toolchain struct{ Channel string } }
	if toml.Unmarshal(data, &t) == nil {
		return t.Toolchain.Channel
	}
	return firstLine(data)
}

// requested finds the version of a package the project asks for, or nil. dirs
// are the folders the command works in, nearest first.
func requested(root, pkg string, dirs []string) *request {
	read := func(dir, name string) (string, []byte) {
		file := path.Join(dir, name)
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(file)))
		if err != nil {
			return file, nil
		}
		return file, data
	}
	if pkg == "go-cgo" { // each of these is a minimum, so the highest satisfies all
		var r *request
		for _, dir := range dirs {
			for _, name := range []string{"go.mod", "go.work"} {
				file, data := read(dir, name)
				for _, m := range goLine.FindAllStringSubmatch(string(data), -1) {
					if v, _ := parseVersion(m[1]); r == nil || slices.Compare(v[:], r.allow[0].lo[:]) > 0 {
						r = &request{file: file, allow: []span{{v, newest}}}
					}
				}
			}
		}
		return r
	}
	for _, f := range versionFiles[pkg] {
		for _, dir := range dirs {
			file, data := read(dir, f.name)
			text := f.read(data)
			if text == "" {
				continue
			}
			if allow := parseRange(pkg, text); pkg == "rust" && (strings.HasPrefix(text, "nightly") || strings.HasPrefix(text, "beta")) {
				return &request{file: file, exotic: text}
			} else if len(allow) > 0 {
				return &request{file: file, allow: allow}
			}
			break // any version, such as lts/* or stable
		}
	}
	return nil
}

// choose narrows a request to one series: this machine's if it satisfies the
// project, or else the first the project allows.
func (r *request) choose(pkg string, here version) span {
	for _, s := range r.allow {
		if s.has(here) {
			return s.and(seriesOf(pkg, version{here[0], here[1] * minorCounts(pkg, here)}))
		}
	}
	return r.allow[0].and(seriesOf(pkg, r.allow[0].lo))
}

func minorCounts(pkg string, v version) int {
	if v[0] < 2 || pkg == "python" {
		return 1
	}
	return 0
}

// workDirs orders the folders a command works in: the ones it names, each
// with the folders above it, then the root, then the ones its scripts name.
func workDirs(files []string, texts ...string) []string {
	folders := map[string]bool{".": true}
	for _, name := range files {
		for dir := path.Dir(name); !folders[dir]; dir = path.Dir(dir) {
			folders[dir] = true
		}
	}
	var out []string
	for _, text := range texts {
		for _, word := range shellWord.FindAllString(text, -1) {
			dir := path.Clean(strings.TrimSuffix(filepath.ToSlash(word), "/..."))
			if slices.Contains(files, dir) {
				dir = path.Dir(dir)
			}
			for ; folders[dir] && dir != "."; dir = path.Dir(dir) {
				if !slices.Contains(out, dir) {
					out = append(out, dir)
				}
			}
		}
		if !slices.Contains(out, ".") {
			out = append(out, ".")
		}
	}
	return out
}
