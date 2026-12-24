package author

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// named is what a command line brings beyond the project's own files. Naming
// a file is what sends it: one Git ignores keeps its place, and one from
// outside the project lands in the job's folder under its own name.
type named struct {
	ctx        context.Context
	root       string // with links resolved, as is every key of dest
	files      map[string]bool
	folders    map[string]bool
	inputs     map[string]string
	dest       map[string]string // local file or folder -> name in the job
	production bool
	scripts    map[string]string // name in the job -> local source the command names
	sent       []string          // added because the command names them
	keep       []string          // ignored places the command names, whose new files come back
	notes      []string
}

// nameFiles finds the files the commands name that the snapshot lacks, and
// rewrites arguments that hold a path from this machine. inputs are the
// caller's --input files by destination, bare the ones given only as a path.
func nameFiles(ctx context.Context, root, tree string, commands [][]string, variables, inputs map[string]string, bare []string, production bool) (*named, error) {
	real, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	n := &named{ctx: ctx, root: real, files: map[string]bool{}, folders: map[string]bool{".": true}, inputs: map[string]string{},
		dest: map[string]string{}, production: production, scripts: map[string]string{}}
	out, err := git(ctx, root, "ls-tree", "-r", "-z", "--name-only", tree).Output()
	if err != nil {
		return nil, err
	}
	for _, name := range strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00") {
		n.files[name] = true
		for dir := path.Dir(name); !n.folders[dir]; dir = path.Dir(dir) {
			n.folders[dir] = true
		}
	}
	for _, dest := range slices.Sorted(maps.Keys(inputs)) {
		if err := n.give(dest, inputs[dest]); err != nil {
			return nil, err
		}
	}
	for _, file := range bare {
		if err := n.give("", file); err != nil {
			return nil, err
		}
	}
	for name, value := range variables {
		if variables[name], err = n.path(value, true); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
	}
	for i := range commands {
		if commands[i], err = n.command(commands[i]); err != nil {
			return nil, err
		}
	}
	return n, n.mentions()
}

func (n *named) abs(name string) string {
	name = filepath.Clean(under(n.root, name))
	if dir, err := filepath.EvalSymlinks(filepath.Dir(name)); err == nil {
		return filepath.Join(dir, filepath.Base(name))
	}
	return name
}

// inside is a file's name within the project.
func (n *named) inside(abs string) (string, bool) {
	rel, err := filepath.Rel(n.root, abs)
	return filepath.ToSlash(rel), err == nil && filepath.IsLocal(rel)
}

// give adds one --input: a file, or every file in a folder.
func (n *named) give(dest, local string) error {
	abs := n.abs(local)
	info, err := os.Stat(abs)
	if err != nil {
		return fmt.Errorf("--input %s: %w", local, err)
	}
	if dest == "" {
		var in bool
		if dest, in = n.inside(abs); !in {
			dest = filepath.Base(abs)
		}
	}
	n.dest[abs] = dest
	if !info.IsDir() {
		return n.add(dest, abs)
	}
	before := len(n.inputs)
	err = filepath.WalkDir(abs, func(file string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "__pycache__" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(abs, file)
		if err != nil {
			return err
		}
		if name := path.Join(dest, filepath.ToSlash(rel)); !n.files[name] {
			return n.add(name, file)
		}
		return nil
	})
	if err == nil && len(n.inputs) == before {
		if name, in := n.inside(abs); !in || !n.folders[name] {
			err = fmt.Errorf("--input %s: the folder has no files", local)
		}
	}
	return err
}

// show is a path as the caller would write it.
func (n *named) show(abs string) string {
	if name, in := n.inside(abs); in {
		return name
	}
	return abs
}

func (n *named) add(dest, abs string) error {
	if in, ok := n.inside(abs); ok && in == dest && n.files[dest] {
		return nil // the snapshot has it
	}
	real, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return err
	}
	for _, name := range []string{dest, abs, real} {
		if credentialFile(filepath.ToSlash(name)) {
			return fmt.Errorf("nothing was sent: %s looks like a credential, and those stay on this machine", n.show(abs))
		}
	}
	if privateKey(real) {
		return fmt.Errorf("nothing was sent: %s holds a private key, and those stay on this machine", n.show(abs))
	}
	if old, ok := n.inputs[dest]; ok && old != real || n.files[dest] || n.folders[dest] {
		return fmt.Errorf("%s would replace %s, which is already in the job. Give it another name with --input NAME=%s", n.show(abs), dest, n.show(abs))
	}
	n.inputs[dest] = real
	return nil
}

var shellWord = regexp.MustCompile("[^\\s'\"`=;|&<>(){}$,]+")

// command rewrites one command for the job.
func (n *named) command(command []string) ([]string, error) {
	command = slices.Clone(command)
	first := filepath.ToSlash(command[0])
	if strings.Contains(first, "/") {
		// This machine's copy of a tool means the tool. The project's lock
		// supplies it, as it filled the virtual environment.
		_, in := n.inside(n.abs(first))
		if strings.Contains(first, "venv/bin/") || !in && path.Base(path.Dir(first)) == "bin" {
			command[0] = path.Base(first)
		} else {
			name, err := n.path(first, true)
			if err != nil {
				return nil, err
			}
			command[0] = "./" + path.Clean(name)
			// A file sent beside the project has no permission bits there.
			if local := n.inputs[path.Clean(name)]; local != "" {
				tool := path.Base(scriptTool([]byte(fileHead(local))))
				if tool == "." {
					tool = "sh"
				}
				command = append([]string{tool}, command...)
				command[1] = path.Clean(name)
				return command, n.arguments(command[2:])
			}
			if !strings.Contains(first, "./") && !filepath.IsAbs(first) {
				command[0] = first
			}
		}
	}
	return command, n.arguments(command[1:])
}

var outputFlag = regexp.MustCompile(`^--?(o|out|output)([-_][a-z-_]*)?=?$`)

func (n *named) arguments(args []string) error {
	for i, arg := range args {
		flag, value := "", arg
		if name, rest, ok := strings.Cut(arg, "="); ok && strings.HasPrefix(arg, "-") {
			flag, value = name+"=", rest
		}
		if value == "" || flag == "" && strings.HasPrefix(value, "-") {
			continue
		}
		if _, err := os.Stat(under(n.root, value)); err != nil && strings.ContainsAny(value, " \t\n;|<>(") {
			var fault error
			args[i] = shellWord.ReplaceAllStringFunc(arg, func(word string) string {
				name, err := n.path(word, false)
				fault = errors.Join(fault, err)
				return name
			})
			if fault != nil {
				return fault
			}
			continue
		}
		if abs := n.abs(value); outputFlag.MatchString(flag) || i > 0 && outputFlag.MatchString(args[i-1]) {
			if name, in := n.inside(abs); in { // a result, even when an earlier run left one here
				n.wrote(name, path.Dir(name))
				args[i] = flag + name
				continue
			}
		}
		name, err := n.path(value, true)
		if err != nil {
			return err
		}
		args[i] = flag + name
	}
	return nil
}

// foreign reports a program built for this kind of machine.
func (n *named) foreign(abs string, info fs.FileInfo) bool {
	if _, in := n.inside(n.abs(abs)); in || !info.Mode().IsRegular() || info.Mode()&0111 == 0 {
		return false
	}
	return !strings.HasPrefix(fileHead(abs), "#!")
}

func fileHead(name string) string {
	f, err := os.Open(name)
	if err != nil {
		return ""
	}
	defer f.Close()
	head, _ := io.ReadAll(io.LimitReader(f, 256))
	return string(head)
}

// path returns an argument as the job should see it, sending the file it
// names when only this machine has it. whole is false for a word within a
// longer argument, which may not be a path at all.
func (n *named) path(arg string, whole bool) (string, error) {
	abs := n.abs(arg)
	name, in := n.inside(abs)
	info, err := os.Stat(abs)
	if in {
		if filepath.IsAbs(arg) {
			arg = name
		}
		switch {
		case err != nil:
			n.wrote(name, path.Dir(name))
		case info.IsDir():
			n.wrote(name)
			n.folder(name)
		case info.Mode().IsRegular() && !n.files[name] && n.inputs[name] == "":
			if n.production {
				return "", fmt.Errorf("a production job needs committed source, and Git ignores %s. If it is data and not code, add --input %s", name, name)
			}
			if err := n.add(name, abs); err != nil {
				return "", err
			}
			n.sent = append(n.sent, name)
			n.wrote(name, path.Dir(name))
			n.script(name, abs)
		default:
			n.script(name, abs)
		}
		return arg, nil
	}
	if !filepath.IsAbs(arg) && !strings.HasPrefix(filepath.ToSlash(arg), "../") {
		return arg, nil
	}
	for given, dest := range n.dest {
		if rel, err := filepath.Rel(given, abs); err == nil && filepath.IsLocal(rel) {
			return path.Join(dest, filepath.ToSlash(rel)), nil
		}
	}
	switch {
	case err != nil:
		if _, parent := os.Stat(filepath.Dir(abs)); whole && parent == nil && filepath.Dir(abs) != filepath.Dir(filepath.Dir(abs)) {
			return "", fmt.Errorf("%s is outside the project. Use a path inside it, such as %s, and the file comes back there", arg, filepath.Base(abs))
		}
		return arg, nil
	case systemFile(info):
		return arg, nil // every machine has its own
	case info.IsDir():
		return "", fmt.Errorf("%s is a folder outside the project. To send it, add --input %s", arg, arg)
	case !info.Mode().IsRegular():
		return arg, nil
	case n.foreign(abs, info):
		return filepath.Base(abs), nil
	case n.production:
		return "", fmt.Errorf("a production job needs committed source, and %s is outside the project. If it is data and not code, add --input %s", arg, arg)
	}
	dest := filepath.Base(abs)
	if err := n.add(dest, abs); err != nil {
		return "", err
	}
	n.dest[abs] = dest
	n.sent = append(n.sent, abs+" as "+dest)
	n.script(dest, abs)
	return dest, nil
}

// wrote notes places the command may write to.
func (n *named) wrote(names ...string) {
	for _, name := range names {
		if name != "." && !slices.Contains(n.keep, name) {
			n.keep = append(n.keep, name)
		}
	}
}

// folder tells the caller about ignored files in a folder the command names.
// It may be where results go, so the files are never sent unasked.
func (n *named) folder(name string) {
	out, err := git(n.ctx, n.root, "ls-files", "-z", "-o", "-i", "--exclude-standard", "--", ":(literal)"+name).Output()
	if err != nil {
		return // the snapshot already read this repository
	}
	for _, file := range strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00") {
		if file == "" || n.inputs[file] != "" || strings.Contains(file, "__pycache__/") || path.Base(file) == ".DS_Store" {
			continue
		}
		if note := fmt.Sprintf("%s holds files that stay here because Git ignores them. If the command reads them, add --input %s", name, name); !slices.Contains(n.notes, note) {
			n.notes = append(n.notes, note)
		}
		return
	}
}

// places are the ignored ones of the paths the command and its scripts name,
// and every declared output. New files there are results.
func (n *named) places(outputs []string) []string {
	var names []string
	for _, name := range n.keep {
		names = append(names, name, name+"/") // a folder pattern matches only the second
	}
	var keep []string
	add := func(name string) {
		name = strings.TrimSuffix(name, "/")
		if name != "" && !slices.ContainsFunc(keep, func(have string) bool { return name == have || strings.HasPrefix(name, have+"/") }) {
			keep = append(keep, name)
		}
	}
	if len(names) > 0 {
		cmd := git(n.ctx, n.root, "check-ignore", "-z", "--stdin")
		cmd.Stdin = strings.NewReader(strings.Join(names, "\x00") + "\x00")
		out, _ := cmd.Output() // exits 1 when nothing is ignored
		found := strings.Split(string(out), "\x00")
		slices.Sort(found)
		for _, name := range found {
			add(name)
		}
	}
	for _, name := range outputs {
		add(name)
	}
	return keep
}

// carried lists the scripts the command names that aren't in the snapshot.
func (n *named) carried() []string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(n.scripts)) {
		if !n.files[name] {
			out = append(out, n.scripts[name])
		}
	}
	return out
}

// LocalFile reports a file only this machine has.
func LocalFile(name string) bool {
	info, err := os.Stat(name)
	return err == nil && info.Mode().IsRegular() && !systemFile(info)
}

func (n *named) script(name, abs string) {
	if slices.Contains([]string{".py", ".sh", ".bash", ".js", ".mjs", ".cjs", ".ts", ".rb", ".r", ".jl", ".pl"}, strings.ToLower(path.Ext(name))) ||
		strings.HasPrefix(fileHead(abs), "#!") {
		n.scripts[name] = abs
	}
}

var quotedText = regexp.MustCompile(`"([^"\\\n]{1,300})"|'([^'\\\n]{1,300})'`)

// mentions reads the scripts the command names for files that stay here. An
// import is certain to fail, so it stops the submission. Any other name might
// be a result, so it is a note.
func (n *named) mentions() error {
	for _, script := range slices.Sorted(maps.Keys(n.scripts)) {
		abs := n.scripts[script]
		info, err := os.Stat(abs)
		if err != nil || info.Size() > maxDocument {
			continue
		}
		text, err := os.ReadFile(abs)
		if err != nil {
			return err
		}
		var imports, reads, fixed []string
		stays := func(local string) (string, bool) {
			local = n.abs(local)
			info, err := os.Stat(local)
			if err != nil || systemFile(info) || credentialFile(filepath.ToSlash(local)) {
				return "", false
			}
			name, in := n.inside(local)
			dest := name
			if !in {
				dest, name = path.Join(path.Dir(script), filepath.Base(local)), local
			}
			if info.IsDir() {
				return name, !in && n.dest[local] == "" || in && !n.folders[name] && !slices.ContainsFunc(slices.Collect(maps.Keys(n.inputs)), func(sent string) bool { return strings.HasPrefix(sent, name+"/") })
			}
			return name, info.Mode().IsRegular() && !n.files[dest] && n.inputs[dest] == ""
		}
		note := func(list *[]string, name string) {
			if !slices.Contains(*list, name) {
				*list = append(*list, name)
			}
		}
		if strings.HasSuffix(script, ".py") {
			for _, module := range importedModules(string(text)) {
				for _, dir := range []string{filepath.Dir(abs), n.root} {
					base := filepath.Join(dir, module)
					found, missing := stays(base + ".py")
					if _, err := os.Stat(filepath.Join(base, "__init__.py")); !missing && err == nil {
						found, missing = stays(base)
					}
					if missing {
						note(&imports, found)
						break
					}
				}
			}
		}
		for _, m := range quotedText.FindAllStringSubmatch(string(text), -1) {
			word := cmp.Or(m[1], m[2])
			if strings.ContainsAny(word, " \t{}%*?<>|:$") || strings.Trim(word, "./") == "" {
				continue
			}
			if filepath.IsAbs(word) {
				if _, missing := stays(word); missing {
					note(&fixed, word)
				}
				continue
			}
			for _, dir := range []string{n.root, filepath.Dir(abs)} {
				local := n.abs(filepath.Join(dir, word))
				name, in := n.inside(local)
				if in {
					n.wrote(name)
				}
				if info, err := os.Stat(local); err == nil && info.Mode().IsRegular() {
					if found, missing := stays(local); missing {
						note(&reads, found)
					}
					break
				}
			}
		}
		add := func(names []string) string { return "--input " + strings.Join(names[:min(5, len(names))], " --input ") }
		if len(imports) > 0 {
			return fmt.Errorf("%s imports %s, which Git ignores or lies outside the project. Nothing was sent. Add %s", script, strings.Join(imports, ", "), add(imports))
		}
		if len(reads) > 0 {
			n.notes = append(n.notes, fmt.Sprintf("%s mentions files that stay here because Git ignores them. If it reads them, add %s", script, add(reads)))
		}
		if len(fixed) > 0 {
			n.notes = append(n.notes, fmt.Sprintf("%s names %s, a path only this machine has. If it reads it, pass the path as an argument", script, strings.Join(fixed, ", ")))
		}
	}
	return nil
}

// importedModules lists the top-level modules a Python file imports.
func importedModules(text string) []string {
	var out []string
	for _, m := range pythonImport.FindAllStringSubmatch(text, -1) {
		names := []string{m[1]}
		if m[1] == "" {
			names = strings.Split(m[2], ",")
		} else if strings.Trim(m[1], ".") == "" { // from . import x
			continue
		}
		for _, name := range names {
			if name = pythonName.FindString(strings.TrimLeft(strings.TrimSpace(name), ".")); name != "" && !slices.Contains(out, name) {
				out = append(out, name)
			}
		}
	}
	return out
}
