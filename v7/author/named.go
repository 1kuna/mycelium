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
	"os/exec"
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
	dir        string // working directory within the checkout
	empty      string // disposable Git root for commands outside a checkout
	root       string // with links resolved
	spelled    string // as the caller sees it
	files      map[string]bool
	folders    map[string]bool
	inputs     map[string]string
	dest       map[string]string // sent local file or folder -> name in the job
	outside    map[string]string // folder elsewhere that results go to -> its stand-in in the job
	makes      map[string]bool   // empty folders to make in the job, as they are here
	production bool
	scripts    map[string]string // name in the job -> local source the command names
	sent       []namedNotice     // added because the command names them
	keep       []string          // ignored places the command names, whose new files come back
	notes      []string
	projects   map[string]FileOwner // one entry per source checkout
	checked    map[string]bool

	trackedOnly bool
}

type namedNotice struct {
	text  string
	bytes int64
}

func (n *named) reportNamed() ([]string, string) {
	slices.SortStableFunc(n.sent, func(a, b namedNotice) int { return cmp.Compare(b.bytes, a.bytes) })
	names := make([]string, 0, len(n.sent))
	var total int64
	for _, input := range n.sent {
		names = append(names, input.text)
		total += input.bytes
	}
	return names, size(total)
}

// nameFiles finds the files the commands name that the snapshot lacks, and
// rewrites arguments that hold a path from this machine. inputs are the
// caller's --input files by destination, bare the ones given only as a path.
func nameFiles(ctx context.Context, root, tree string, commands [][]string, variables, inputs map[string]string, bare []string, production bool, dir, empty string, trackedOnly bool) (*named, error) {
	real, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	n := &named{ctx: ctx, dir: dir, empty: empty, root: real, spelled: root, outside: map[string]string{}, makes: map[string]bool{}, files: map[string]bool{}, folders: map[string]bool{".": true}, inputs: map[string]string{},
		dest: map[string]string{}, production: production, trackedOnly: trackedOnly, scripts: map[string]string{}, projects: map[string]FileOwner{}, checked: map[string]bool{}}
	out, err := git(ctx, cmp.Or(empty, root), "ls-tree", "-r", "-z", "--name-only", tree).Output()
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
	for _, name := range slices.Sorted(maps.Keys(variables)) {
		value := variables[name]
		if variables[name], err = n.path(value, true, false); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		n.noteMapping(value, variables[name])
	}
	for i := range commands {
		if commands[i], err = n.command(commands[i]); err != nil {
			return nil, err
		}
	}
	return n, n.mentions()
}

// abs resolves the links above a file. A path through an ignored link in the
// project, such as out -> another disk, stays a path in the project.
func (n *named) abs(name string) string {
	name = filepath.Clean(under(filepath.Join(n.root, n.dir), name))
	real := name
	for dir := filepath.Dir(name); ; dir = filepath.Dir(dir) {
		if found, err := filepath.EvalSymlinks(dir); err == nil {
			rel, _ := filepath.Rel(dir, name)
			real = filepath.Join(found, rel)
			break
		}
		if dir == filepath.Dir(dir) {
			break
		}
	}
	if _, in := n.inside(real); in {
		return real
	}
	for _, root := range []string{n.root, n.spelled} {
		if rel, err := filepath.Rel(root, name); err == nil && filepath.IsLocal(rel) {
			if local := filepath.ToSlash(rel); !n.files[n.link(local)] {
				return filepath.Join(n.root, rel)
			}
		}
	}
	return real
}

// link is the part of a name up to its first symbolic link, which is as far
// as Git looks, or the whole name.
func (n *named) link(name string) string {
	for i, c := range name + "/" {
		if c != '/' || i == 0 {
			continue
		}
		if info, err := os.Lstat(filepath.Join(n.root, name[:i])); err == nil && info.Mode()&fs.ModeSymlink != 0 {
			return name[:i]
		}
	}
	return name
}

// inside is a file's name within the project.
func (n *named) inside(abs string) (string, bool) {
	rel, err := filepath.Rel(n.root, abs)
	return filepath.ToSlash(rel), err == nil && filepath.IsLocal(rel)
}

func (n *named) inSnapshot(name, abs string) bool {
	real, err := filepath.EvalSymlinks(abs)
	target, in := n.inside(real)
	return err == nil && in && n.files[name] && n.files[target]
}

// give adds one --input: a file, or every file in a folder. It says how much
// a folder sends, and which of its files are really somewhere else.
func (n *named) give(dest, local string) error {
	abs := n.abs(local)
	info, err := os.Stat(abs)
	if err != nil {
		return fmt.Errorf("--input %s: %w", local, err)
	}
	explicit := dest != ""
	name, in := n.inside(abs)
	if !explicit {
		if dest = name; !in {
			dest = filepath.Base(abs)
		}
	}
	n.dest[abs] = dest
	if !info.IsDir() {
		if _, had := n.inputs[dest]; !had && !(in && name == dest && n.files[name]) {
			n.sent = append(n.sent, namedNotice{n.show(abs) + " (" + size(info.Size()) + ")", info.Size()})
		}
		return n.add(dest, abs, explicit)
	}
	if n.empty != "" {
		return fmt.Errorf("nothing sent. Name individual files instead of folder %q", local)
	}
	top, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return err
	}
	var count, bytes int64
	var secrets, links []string
	var firstSecret string
	var walk func(dir, to string, above []string) error
	walk = func(dir, to string, above []string) error {
		real, err := filepath.EvalSymlinks(dir)
		if err != nil || slices.Contains(above, real) || returnStaging(real) {
			return err
		}
		above = append(slices.Clip(above), real)
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			file, name := filepath.Join(dir, entry.Name()), path.Join(to, entry.Name())
			info, err := os.Stat(file)
			if err != nil && entry.Type()&fs.ModeSymlink != 0 {
				continue // a broken link is broken here too
			}
			if err != nil {
				return err
			}
			skip := entry.Name() == ".git" || entry.Name() == "__pycache__"
			if skip || !info.IsDir() && !info.Mode().IsRegular() {
				continue
			}
			if entry.Type()&fs.ModeSymlink != 0 {
				target, err := filepath.EvalSymlinks(file)
				if err != nil {
					return err
				}
				rel, err := filepath.Rel(top, target)
				if err != nil || !filepath.IsLocal(rel) {
					links = append(links, n.show(file)+" -> "+target)
					continue
				}
			}
			if n.files[name] {
				continue
			}
			if info.IsDir() {
				if err := walk(file, name, above); err != nil {
					return err
				}
				continue
			}
			if _, had := n.inputs[name]; had {
				continue
			}
			var secret *secretError
			if err := n.add(name, file, false); errors.As(err, &secret) {
				if secrets = append(secrets, n.show(file)); len(secrets) == 1 {
					firstSecret = name
				}
				continue
			} else if err != nil {
				return err
			}
			count++
			bytes += info.Size()
		}
		return nil
	}
	if err := walk(abs, dest, nil); err != nil {
		return err
	}
	if len(secrets) > 0 {
		return &secretError{secrets, firstSecret}
	}
	if count == 0 && !(in && n.folders[name]) {
		if len(links) != 0 {
			return fmt.Errorf("nothing sent. Skipped links outside %s: %s", local, strings.Join(links, ", "))
		}
		return fmt.Errorf("--input %s: the folder has no files", local)
	}
	if count > 0 {
		n.sent = append(n.sent, namedNotice{fmt.Sprintf("%s (%d files, %s)", n.show(abs), count, size(bytes)), bytes})
	}
	if len(links) > 0 {
		n.notes = append(n.notes, fmt.Sprintf("%s holds links to files elsewhere (%d), which stay here: %s", n.show(abs), len(links), strings.Join(links[:min(5, len(links))], ", ")))
	}
	return nil
}

func size(bytes int64) string {
	switch {
	case bytes >= 1e9:
		return fmt.Sprintf("%.1f GB", float64(bytes)/1e9)
	case bytes >= 1e6:
		return fmt.Sprintf("%.1f MB", float64(bytes)/1e6)
	}
	return fmt.Sprintf("%d KB", (bytes+999)/1000)
}

// Names that usually hold a secret. A caller who means to send one can say so.
var likelySecret = regexp.MustCompile(`(?i)(^|/)(\.(ssh|aws|gnupg|kube|docker)/.+|application_default_credentials\.json|client_secrets?[^/]*\.json|credentials(\.[a-z]+)?|secrets?(\.(ya?ml|json|toml|txt|ini))?|([^/]*[._-])?(token|passwords?|passwd|api[_-]?keys?)(\.(txt|json|ya?ml|toml|csv))?|[^/]*kubeconfig(\.ya?ml)?|auth\.json|\.htpasswd|service[_-]?account[^/]*\.json|id_(rsa|dsa|ecdsa|ed25519)([_-][^/.]*)?|[^/]+\.(p12|pfx|jks|keystore|kdbx|ppk)|\.pgpass|[^/]+\.env)$`)

type secretError struct {
	names []string
	dest  string // the first one's name in the job
}

func (e *secretError) Error() string {
	more := ""
	if len(e.names) > 5 {
		more = fmt.Sprintf(" and %d more", len(e.names)-5)
	}
	return fmt.Sprintf("nothing was sent, because credentials stay on this machine. By name, this may hold one: %s%s. To send a file anyway, add --input %s=%s",
		strings.Join(e.names[:min(5, len(e.names))], ", "), more, e.dest, e.names[0])
}

// show is a path as the caller would write it.
func (n *named) show(abs string) string {
	if name, in := n.inside(abs); in {
		return name
	}
	return abs
}

// add sends one file. meant is true when the caller named both the file and
// its place in the job.
func (n *named) add(dest, abs string, meant bool) error {
	if in, ok := n.inside(abs); ok && in == dest && n.files[dest] {
		return nil // the snapshot has it
	}
	real, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return err
	}
	if err := n.rememberProject(real); err != nil {
		return err
	}
	if n.inputs[dest] == real {
		return nil
	}
	if n.empty != "" {
		if err := n.checkLoose(dest, abs); err != nil {
			return err
		}
	}
	for _, name := range []string{dest, abs, real} {
		name = filepath.ToSlash(name)
		if !meant && likelySecret.MatchString(name) && !credentialFile(name) {
			return &secretError{[]string{n.show(abs)}, dest}
		}
		if holdsCredential(name, real) {
			return fmt.Errorf("nothing was sent: %s looks like a credential, and those stay on this machine", n.show(abs))
		}
	}
	if privateKey(real) {
		return fmt.Errorf("nothing was sent: %s holds a private key, and those stay on this machine", n.show(abs))
	}
	if n.inputs[dest] != "" || n.files[dest] || n.folders[dest] {
		return fmt.Errorf("%s would replace %s, which is already in the job. Give it another name with --input NAME=%s", n.show(abs), dest, n.show(abs))
	}
	n.inputs[dest] = real
	return nil
}

// FileOwner keeps the source's canonical name separate from aliases.
type FileOwner struct {
	Root, Project string
	Hints         []string
}

// Check the actual target of directly named links. Cache directories so a
// folder of inputs only needs one Git lookup per checkout.
func (n *named) rememberProject(real string) error {
	if n.empty != "" {
		return nil
	} // checkLoose already rejects crossing a boundary
	dir := filepath.Dir(real)
	if info, err := os.Stat(real); err == nil && info.IsDir() {
		dir = real
	}
	for dir != n.root && !n.checked[dir] {
		n.checked[dir] = true
		for _, marker := range []string{".git", ".mycelium/adapter.yaml"} {
			_, err := os.Lstat(filepath.Join(dir, marker))
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			name, _, hints, err := commandProject(dir, marker != ".git")
			if err != nil {
				return err
			}
			n.projects[dir] = FileOwner{Root: dir, Project: name, Hints: hints}
			return nil
		}
		if dir == filepath.Dir(dir) {
			break
		}
		dir = filepath.Dir(dir)
	}
	return nil
}

var shellWord = regexp.MustCompile("[^\\s'\"`=;|&<>(){}$,]+")

func localTool(first string, in bool) bool {
	return strings.Contains(first, "venv/bin/") || !in && path.Base(path.Dir(first)) == "bin"
}

// command rewrites one command for the job.
func (n *named) command(command []string) ([]string, error) {
	command = slices.Clone(command)
	original := command[0]
	first := filepath.ToSlash(original)
	if strings.Contains(first, "/") {
		// This machine's copy of a tool means the tool. The project's lock
		// supplies it, as it filled the virtual environment.
		_, in := n.inside(n.abs(first))
		if localTool(first, in) {
			command[0] = path.Base(first)
		} else {
			name, err := n.path(first, true, false)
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
				n.noteMapping(original, command[1])
				return command, n.arguments(command, 2)
			}
			if !strings.Contains(first, "./") && !filepath.IsAbs(first) {
				command[0] = first
			}
		}
	}
	n.noteMapping(original, command[0])
	return command, n.arguments(command, 1)
}

var outputFlag = regexp.MustCompile(`^(o|out|output)([-_]?[a-z-_]*)?=?$`)
var assignment = regexp.MustCompile(`^[-+~A-Za-z_][\w./@-]*=`)

// RebaseCommand keeps PATH programs and literal arguments intact when a
// suggested retry changes directories. Apply the same script and assignment
// rules used to name files for the original submission.
func RebaseCommand(root string, args []string, rebase func(string) string) []string {
	_, command, _ := leadingVariables(args)
	program := len(args) - len(command)
	out := slices.Clone(args)
	for i, word := range args {
		if i == program {
			first := filepath.ToSlash(word)
			abs, _ := filepath.Abs(word)
			rel, _ := filepath.Rel(root, abs)
			if len(scriptCommand(command)) == len(command) && (!strings.Contains(first, "/") || localTool(first, filepath.IsLocal(rel))) {
				continue
			}
			if LocalFile(word) {
				out[i] = rebase(word)
				if !strings.Contains(filepath.ToSlash(out[i]), "/") {
					out[i] = "./" + out[i]
				}
			}
			continue
		}
		flag, value := argumentValue(word)
		if value != "" && LocalFile(value) {
			out[i] = flag + rebase(value)
		}
	}
	return out
}

func argumentValue(arg string) (string, string) {
	flag := assignment.FindString(arg)
	if flag == "" && strings.HasPrefix(arg, "-") {
		return "", ""
	}
	return flag, strings.TrimPrefix(arg, flag)
}

// inlineArgument locates the shell's command string, which can be a single
// word that also looks like a standalone file argument.
func inlineArgument(command []string) int {
	switch path.Base(filepath.ToSlash(command[0])) {
	case "sh", "bash", "dash", "zsh", "ksh", "ash", "fish":
	default:
		return -1
	}
	for i := 1; i < len(command); i++ {
		arg := command[i]
		if arg == "--" || len(arg) < 2 || !strings.ContainsAny(arg[:1], "-+") {
			break
		}
		switch arg {
		case "-o", "+o", "-O", "+O", "--rcfile", "--init-file":
			i++
			continue
		case "--command":
			return i + 1
		}
		if strings.HasPrefix(arg, "--command=") {
			return i
		}
		if arg[0] == '-' && arg[1] != '-' && strings.ContainsRune(arg[1:], 'c') {
			if i+1 < len(command) && command[i+1] == "--" {
				i++
			}
			return i + 1
		}
	}
	return -1
}

func (n *named) note(note string) {
	if !slices.Contains(n.notes, note) {
		n.notes = append(n.notes, note)
	}
}

func (n *named) noteMapping(from, to string) {
	if from != to {
		n.note(fmt.Sprintf("Worker path: %q becomes %q", from, to))
	}
}

func (n *named) arguments(command []string, start int) error {
	inline := inlineArgument(command)
	previous := ""
	for i := start; i < len(command); i++ {
		arg := command[i]
		flag, value := argumentValue(arg)
		output := outputFlag.MatchString(strings.TrimLeft(flag, "-+~")) || flag == "" && strings.HasPrefix(previous, "-") && outputFlag.MatchString(strings.TrimLeft(previous, "-"))
		previous = arg
		if i == inline {
			source, hasPrefix := strings.CutPrefix(arg, "--command=")
			script, err := n.inlinePaths(source, command[0])
			if err != nil {
				return err
			}
			if hasPrefix {
				script = "--command=" + script
			}
			command[i] = script
			continue
		}
		if value == "" {
			continue
		}
		if _, err := os.Stat(under(filepath.Join(n.root, n.dir), value)); err != nil && strings.ContainsAny(value, " \t\n;|<>(") {
			rewritten, err := n.inlinePaths(arg, "")
			if err != nil {
				return err
			}
			command[i] = rewritten
			continue
		}
		name, err := n.path(value, true, output)
		if err != nil {
			return err
		}
		n.noteMapping(value, name)
		command[i] = flag + name
	}
	return nil
}

func (n *named) inlinePaths(text, shell string) (string, error) {
	var outputs map[int]bool
	var bodies [][2]int
	if shell != "" {
		var err error
		outputs, bodies, err = inlineOutputs(shell, text)
		if err != nil {
			return n.legacyInlinePaths(text)
		}
	}
	var out strings.Builder
	end := 0
	for _, at := range shellWord.FindAllStringIndex(text, -1) {
		start, stop := at[0], at[1]
		word := text[start:stop]
		out.WriteString(text[end:start])
		end = stop
		for len(bodies) > 0 && start >= bodies[0][1] {
			bodies = bodies[1:]
		}
		if len(bodies) > 0 && start >= bodies[0][0] {
			out.WriteString(word)
			continue
		}
		whole := word == text && filepath.IsLocal(word)
		output := false
		if filepath.IsAbs(word) || strings.HasPrefix(filepath.ToSlash(word), "../") {
			_, inside := n.inside(n.abs(word))
			if !inside {
				// The matcher may only have found a fragment of a quoted,
				// escaped, or expanded path. Never stage that fragment.
				after := text[stop:]
				quote := byte(0)
				if start > 0 && strings.ContainsRune("'\"", rune(text[start-1])) {
					quote = text[start-1]
				}
				if strings.ContainsAny(word, "\\*?[") || quote != 0 && (after == "" || after[0] != quote) ||
					quote == 0 && after != "" && strings.ContainsRune("$`{", rune(after[0])) {
					out.WriteString(word)
					continue
				}
				output = outputs[start]
			}
		}
		name, err := n.path(word, whole, output)
		if err != nil {
			return "", err
		}
		n.noteMapping(word, name)
		out.WriteString(name)
	}
	out.WriteString(text[end:])
	return out.String(), nil
}

// Keep the original mapping when we cannot identify shell syntax. In that
// case an unrecognized output still needs the stand-in it previously used.
func (n *named) legacyInlinePaths(text string) (string, error) {
	if _, err := os.Stat(under(filepath.Join(n.root, n.dir), text)); err == nil || !strings.ContainsAny(text, " \t\n;|<>(") {
		name, err := n.path(text, true, false)
		if err == nil {
			n.noteMapping(text, name)
		}
		return name, err
	}
	if n.empty != "" {
		return text, nil
	}
	var fault error
	text = shellWord.ReplaceAllStringFunc(text, func(word string) string {
		name, err := n.path(word, true, false)
		fault = errors.Join(fault, err)
		if err == nil {
			n.noteMapping(word, name)
		}
		return name
	})
	return text, fault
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
// longer argument, which may not be a path at all. output is true when its
// flag says the command writes there.
func (n *named) path(arg string, whole, output bool) (string, error) {
	if !whole && n.empty != "" {
		return arg, nil
	}
	abs := n.abs(arg)
	name, in := n.inside(abs)
	info, err := os.Stat(abs)
	if in {
		original := arg
		if filepath.IsAbs(arg) {
			arg = n.relative(name)
		}
		switch {
		case err != nil:
			n.wrote(name, path.Dir(name))
		case info.IsDir():
			n.wrote(name)
			n.folder(name)
		case info.Mode().IsRegular() && n.trackedOnly && n.inputs[name] == "":
			spelled, _ := n.inside(under(filepath.Join(n.root, n.dir), original))
			if !n.files[n.link(spelled)] || !n.inSnapshot(name, abs) {
				return "", fmt.Errorf("nothing sent. %q is outside the Git snapshot. Use git add for the file or --input %q", original, original)
			}
			n.script(name, abs)
		case info.Mode().IsRegular() && !n.files[name] && n.inputs[name] == "":
			if n.dir != "" {
				return "", fmt.Errorf("nothing sent. Git ignores %q. Check with git check-ignore -v -- %q", arg, arg)
			}
			if n.production {
				return "", fmt.Errorf("a production job needs committed source, and Git ignores %s. If it is data and not code, add --input %s", name, name)
			}
			if err := n.add(name, abs, false); err != nil {
				return "", err
			}
			n.sent = append(n.sent, namedNotice{name + " (" + size(info.Size()) + ")", info.Size()})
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
	if dest := n.givenPath(abs); dest != "" {
		return dest, nil
	}
	if err == nil && !info.IsDir() && !info.Mode().IsRegular() {
		return arg, nil // such as /dev/null
	}
	if n.trackedOnly && err == nil && info.Mode().IsRegular() {
		return "", fmt.Errorf("nothing sent. %q is outside the checkout. Use --input %q", arg, arg)
	}
	if !whole && !output && err != nil {
		return arg, nil
	}
	if !whole && err == nil && info.IsDir() {
		return arg, nil
	}
	if err != nil || whole && output {
		// A result for a folder elsewhere. The job writes to a stand-in, and
		// the files come back to the folder named here.
		dir := abs
		if err != nil || !info.IsDir() {
			for dir = filepath.Dir(abs); ; dir = filepath.Dir(dir) {
				if _, err := os.Stat(dir); err == nil {
					break
				}
			}
		}
		if dir == filepath.Dir(dir) || !writable(dir) {
			return arg, nil // a local run couldn't write there either
		}
		if n.outside[dir] == "" {
			n.outside[dir] = n.free("outside-" + filepath.Base(dir))
			n.makes[n.outside[dir]] = true
		}
		rel, _ := filepath.Rel(dir, abs)
		dest := path.Join(n.outside[dir], filepath.ToSlash(rel))
		if err != nil {
			return n.relative(dest), nil
		}
		if !info.IsDir() { // the command may add to it
			n.dest[abs] = dest
			n.sent = append(n.sent, namedNotice{abs + " (" + size(info.Size()) + ")", info.Size()})
			return n.relative(dest), n.add(dest, abs, false)
		}
		if entries, _ := os.ReadDir(abs); len(entries) > 0 {
			n.notes = append(n.notes, fmt.Sprintf("%s holds files that stay here. If the command reads them, add --input %s", arg, arg))
		}
		return n.relative(dest), nil
	}
	switch {
	case systemFile(info):
		return arg, nil // every machine has its own
	case info.IsDir():
		return "", fmt.Errorf("%s is a folder outside the project. To send it, add --input %s", arg, arg)
	case n.foreign(abs, info):
		return filepath.Base(abs), nil
	case n.production:
		return "", fmt.Errorf("a production job needs committed source, and %s is outside the project. If it is data and not code, add --input %s", arg, arg)
	}
	dest := n.free(filepath.Base(abs))
	if err := n.add(dest, abs, false); err != nil {
		return "", err
	}
	n.dest[abs] = dest
	n.sent = append(n.sent, namedNotice{fmt.Sprintf("%s (%s) as %s", abs, size(info.Size()), dest), info.Size()})
	n.script(dest, abs)
	return n.relative(dest), nil
}

func (n *named) givenPath(abs string) string {
	for given, dest := range n.dest {
		if rel, err := filepath.Rel(given, abs); err == nil && filepath.IsLocal(rel) {
			return n.relative(path.Join(dest, filepath.ToSlash(rel)))
		}
	}
	return ""
}

// free is a name the job doesn't use yet.
func (n *named) free(name string) string {
	taken := func(name string) bool {
		return n.files[name] || n.folders[name] || n.inputs[name] != "" || n.makes[name]
	}
	out := name
	for i := 2; taken(out); i++ {
		out = fmt.Sprintf("%d-%s", i, name)
	}
	return out
}

// homes says where files the job got under another name belong here.
func (n *named) homes() map[string]string {
	homes := map[string]string{}
	for _, places := range []map[string]string{n.outside, n.dest} {
		for abs, dest := range places {
			if name, in := n.inside(abs); !in {
				homes[dest] = abs
			} else if name != dest {
				homes[dest] = name
			}
		}
	}
	return homes
}

// wrote notes places the command may write to.
func (n *named) wrote(names ...string) {
	for _, name := range names {
		name = n.link(name)
		if info, err := os.Stat(filepath.Join(n.root, name)); err == nil && info.IsDir() && !n.folders[name] && !cacheFolder(filepath.Join(n.root, name)) {
			n.makes[name] = true
		}
		if name != "." && !slices.Contains(n.keep, name) {
			n.keep = append(n.keep, name)
		}
	}
}

// cacheFolder is one that tools fill again by themselves.
func cacheFolder(dir string) bool {
	for _, mark := range []string{"pyvenv.cfg", "CACHEDIR.TAG"} {
		if _, err := os.Stat(filepath.Join(dir, mark)); err == nil {
			return true
		}
	}
	return filepath.Base(dir) == "node_modules" || filepath.Base(dir) == ".git"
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

// protected keeps inferred paths out of the extra-file budget without
// turning them into required outputs. Without --output everything returns.
func (n *named) protected(outputs []string) []string {
	if len(outputs) == 0 {
		return nil
	}
	// Only explicit declarations are globs. A shell argument such as "*"
	// must not make every temporary file a named result.
	literal := strings.NewReplacer("[", "[[]", "*", "[*]", "?", "[?]")
	paths := slices.Clone(outputs)
	for _, name := range slices.Concat(n.keep, slices.Collect(maps.Keys(n.homes()))) {
		paths = append(paths, literal.Replace(name))
	}
	slices.Sort(paths)
	return slices.Compact(paths)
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
	if len(names) > 0 && n.empty == "" {
		cmd := git(n.ctx, n.root, "check-ignore", "-z", "--stdin")
		cmd.Stdin = strings.NewReader(strings.Join(names, "\x00") + "\x00")
		out, err := cmd.Output()
		// Git can report some ignored paths before rejecting a later path.
		found := strings.Split(string(out), "\x00")
		slices.Sort(found)
		for _, name := range found {
			add(name)
		}
		var exit *exec.ExitError
		if err != nil && !(errors.As(err, &exit) && exit.ExitCode() == 1) {
			n.notes = append(n.notes, fmt.Sprintf("could not find ignored return paths (%v). Declare outputs explicitly to bring them back", err))
		}
	}
	for _, name := range slices.Sorted(maps.Keys(n.homes())) {
		add(name)
	}
	for _, name := range outputs {
		add(name)
	}
	return keep
}

// LocalFile reports a file only this machine has.
func LocalFile(name string) bool {
	info, err := os.Stat(name)
	return err == nil && info.Mode().IsRegular() && (filepath.IsLocal(name) || !systemFile(info))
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
	scripts := slices.Sorted(maps.Keys(n.scripts))
	roots := map[string]string{}
	for i := 0; i < len(scripts); i++ {
		script := scripts[i]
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
			if err != nil || !n.trackedOnly && systemFile(info) || credentialFile(filepath.ToSlash(local)) {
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
			if n.trackedOnly {
				return name, info.Mode().IsRegular() && n.inputs[dest] == "" && (!in || !n.inSnapshot(dest, local))
			}
			return name, info.Mode().IsRegular() && !n.files[dest] && n.inputs[dest] == ""
		}
		note := func(list *[]string, name string) {
			if !slices.Contains(*list, name) {
				*list = append(*list, name)
			}
		}
		if n.empty != "" && strings.HasSuffix(script, ".py") {
			tree := scriptTree{pythonRoot: cmp.Or(roots[script], path.Dir(script)), imports: map[string]bool{}}
			present := func(name string) bool {
				info, err := os.Lstat(filepath.Join(n.root, name))
				return err == nil && !info.IsDir()
			}
			tree.pythonImports(script, string(text), present, func(name string) {
				if err != nil || n.inputs[name] != "" || !present(name) {
					return
				}
				local := filepath.Join(n.root, name)
				if err = n.add(name, local, false); err != nil {
					return
				}
				info, statErr := os.Stat(n.inputs[name])
				if statErr != nil {
					err = statErr
					return
				}
				n.sent = append(n.sent, namedNotice{name + " (" + size(info.Size()) + ")", info.Size()})
				n.scripts[name], roots[name] = local, tree.pythonRoot
				scripts = append(scripts, name)
			})
			if err != nil {
				return err
			}
		} else if strings.HasSuffix(script, ".py") {
			for _, module := range importedModules(string(text)) {
				for _, dir := range []string{filepath.Dir(abs), n.root} {
					base := filepath.Join(dir, module)
					found, missing := stays(base + ".py")
					if _, err := os.Stat(filepath.Join(base, "__init__.py")); !missing && err == nil {
						target := base
						if n.trackedOnly {
							target = filepath.Join(base, "__init__.py")
						}
						found, missing = stays(target)
					}
					if missing {
						real, err := filepath.EvalSymlinks(under(n.root, found))
						if err != nil {
							return err
						}
						if err := n.rememberProject(real); err != nil {
							return err
						}
						note(&imports, found)
						break
					}
				}
			}
		}
		// Outside a checkout a quoted word is not evidence that a file
		// is safe to send, or even that the script reads it.
		if n.empty != "" {
			continue
		}
		var words []string
		for _, m := range quotedText.FindAllStringSubmatch(string(text), -1) {
			words = append(words, cmp.Or(m[1], m[2]))
		}
		if shellScript(script, string(text)) {
			words = append(words, shellWord.FindAllString(string(text), -1)...) // these need no quotes
		}
		slices.Sort(words)
		for _, word := range slices.Compact(words) {
			if strings.ContainsAny(word, " \t{}%*?<>|:$") || strings.Trim(word, "./") == "" {
				continue
			}
			if slices.Contains(strings.Split(filepath.ToSlash(word), "/"), ".git") {
				continue
			}
			if filepath.IsAbs(word) {
				if _, missing := stays(word); missing {
					note(&fixed, word)
				}
				continue
			}
			for _, dir := range []string{filepath.Join(n.root, n.dir), filepath.Dir(abs)} {
				local := n.abs(filepath.Join(dir, word))
				name, in := n.inside(local)
				if in {
					n.wrote(name, path.Dir(name))
				}
				if info, err := os.Stat(local); err == nil && info.Mode().IsRegular() {
					if found, missing := stays(local); missing {
						real, err := filepath.EvalSymlinks(local)
						if err != nil {
							return err
						}
						if err := n.rememberProject(real); err != nil {
							return err
						}
						note(&reads, found)
					}
					break
				}
			}
		}
		add := func(names []string) string {
			names = names[:min(5, len(names))]
			args := make([]string, 0, len(names))
			for _, name := range names {
				if !filepath.IsAbs(name) {
					name = n.relative(name)
				}
				args = append(args, "--input "+name)
			}
			return strings.Join(args, " ")
		}
		if len(imports) > 0 {
			if n.trackedOnly {
				return fmt.Errorf("nothing sent. %s imports %s outside the Git snapshot. Use git add for project files or add %s", script, strings.Join(imports, ", "), add(imports))
			}
			return fmt.Errorf("%s imports %s, which Git ignores or lies outside the project. Nothing was sent. Add %s", script, strings.Join(imports, ", "), add(imports))
		}
		if len(reads) > 0 {
			reason := "because Git ignores them"
			if n.trackedOnly {
				reason = "because they are outside the Git snapshot"
			}
			n.notes = append(n.notes, fmt.Sprintf("%s mentions files that stay here %s. If it reads them, add %s", script, reason, add(reads)))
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

func (n *named) relative(name string) string {
	if n.dir == "" {
		return name
	}
	rel, _ := filepath.Rel(n.dir, name)
	return filepath.ToSlash(rel)
}
