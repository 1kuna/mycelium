package author

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/pelletier/go-toml/v2"
	"gopkg.in/yaml.v3"

	"mycelium/v7/localfs"
)

// packages names the conda-forge package for a tool a project may call.
// Workers aren't expected to have these. A shell, Git, make and a C compiler
// come with the machine.
var packages = map[string]string{
	"uv": "uv", "uvx": "uv", "node": "nodejs", "npm": "nodejs", "npx": "nodejs", "pnpm": "pnpm", "yarn": "yarn",
	"bun": "bun", "deno": "deno", "go": "go", "cargo": "rust", "rustc": "rust", "java": "openjdk", "ruby": "ruby",
	"ffmpeg": "ffmpeg", "ffprobe": "ffmpeg", "magick": "imagemagick", "sqlite3": "sqlite", "jq": "jq", "rg": "ripgrep",
	"pdfinfo": "poppler", "pdftotext": "poppler", "pdftoppm": "poppler", "nginx": "nginx",
	"cmake": "cmake", "ninja": "ninja", "just": "just", "python": "python",
}

// A tool named as a whole string, or where a shell looks for a command. Tests
// often skip when a tool is missing, so what the code names counts, not only
// what the command starts with.
var toolMention = `(["'](` + toolNames + `|git|python3\.[0-9]+)["'])|((^|[;&|(]|&&|then|do|exec|command -v|which)[[:space:]]*(` + toolNames + `|git|python3\.[0-9]+)([[:space:]]|$))`
var toolNames = strings.Join(slices.Sorted(maps.Keys(packages)), "|")

const pythonAsk = `--python[ =]+["']?(3\.[0-9]+(\.[0-9]+)?)`

var scriptMention = regexp.MustCompile(`(?m)` + toolMention + `|` + pythonAsk)
var pythonRequest = regexp.MustCompile(pythonAsk)
var toolName = regexp.MustCompile(`\b(python3\.[0-9]+|` + toolNames + `|git)\b`)

var codeFiles = []string{"*.py", "*.sh", "*.bash", "*.js", "*.mjs", "*.cjs", "*.ts", "*.tsx", "*.go", "*.rs", "*.rb", "*.swift",
	"package.json", "*Makefile", "*justfile", ":(exclude)*node_modules/*"}

// mentionedTools lists the tools the source calls by name.
// scripts are files the job gets beside the tree.
func mentionedTools(ctx context.Context, root, tree string, command, scripts []string) (map[string]bool, error) {
	args := append([]string{"grep", "-I", "-h", "-o", "-E", "-e", toolMention, "-e", pythonAsk, tree, "--"}, codeFiles...)
	for _, word := range command { // a script needs no extension
		if name := path.Clean(filepath.ToSlash(word)); strings.Contains(name, "/") && inputName(name) {
			args = append(args, ":(literal)"+name)
		}
	}
	out, err := git(ctx, root, args...).Output()
	var exit *exec.ExitError
	if err != nil && (!errors.As(err, &exit) || exit.ExitCode() != 1) { // 1 is no match
		return nil, errors.New("cannot search the project for the tools it uses")
	}
	for _, script := range scripts {
		text, err := os.ReadFile(script)
		if err != nil {
			return nil, err
		}
		for _, line := range scriptMention.FindAll(text, -1) {
			out = append(append(out, line...), '\n')
		}
	}
	found := map[string]bool{}
	for _, name := range toolName.FindAllString(string(out), -1) {
		found[name] = true
	}
	for _, m := range pythonRequest.FindAllStringSubmatch(string(out), -1) {
		found["python"+m[1]] = true
	}
	for _, word := range strings.Fields(strings.Join(command, " ")) {
		if packages[word] != "" || python3Minor.MatchString(word) {
			found[word] = true
		}
	}
	return found, nil
}

// toolLock is the project's own declaration of its tools: pixi.lock in the
// root, or else the only one below the directory of the script that runs.
func toolLock(ctx context.Context, root, tree string, command []string) (string, error) {
	out, err := git(ctx, root, "ls-tree", "-r", "-z", "--name-only", tree).Output()
	if err != nil {
		return "", err
	}
	files := strings.Split(string(out), "\x00")
	if slices.Contains(files, "pixi.lock") {
		return "pixi.lock", nil
	}
	dir := ""
	for _, arg := range command {
		if name := path.Clean(filepath.ToSlash(arg)); strings.Contains(name, "/") && slices.Contains(files, name) {
			dir = path.Dir(name) + "/"
			break
		}
	}
	var locks []string
	for _, name := range files {
		if path.Base(name) == "pixi.lock" && strings.HasPrefix(name, dir) {
			locks = append(locks, name)
		}
	}
	if len(locks) == 1 {
		return locks[0], nil
	}
	return "", nil
}

var toolVersion = regexp.MustCompile(`\d+(\.\d+)*`)

// generatedTools locks the mentioned tools at the release series this
// machine runs, for every kind of worker. A tool that is missing here too is
// left out: the suite already runs without it on this machine.
func generatedTools(ctx context.Context, root string, tools map[string]bool) (environment, []string, error) {
	want := map[string]string{}
	for tool := range tools {
		pkg := packages[tool]
		if pkg == "" || pkg == "python" || want[pkg] != "" {
			continue
		}
		// npm has its own version, so ask the tool the package is named for.
		tool = cmp.Or(map[string]string{"nodejs": "node", "rust": "rustc"}[pkg], tool)
		exe, err := exec.LookPath(tool)
		if err != nil {
			continue
		}
		arg := "--version"
		switch pkg {
		case "go":
			arg = "version"
		case "ffmpeg", "openjdk":
			arg = "-version"
		}
		cmd := exec.CommandContext(ctx, exe, arg)
		cmd.Dir = os.TempDir() // a project's own version files don't describe this executable
		out, _ := cmd.CombinedOutput()
		want[pkg] = series(toolVersion.FindString(string(out)))
	}
	if len(want) == 0 {
		return environment{}, nil, nil
	}
	// The source may ask for one Python by name, down to its patch release.
	python := ""
	for _, tool := range slices.Sorted(maps.Keys(tools)) {
		if v, ok := strings.CutPrefix(tool, "python"); ok && v != "" && (python == "" || strings.HasPrefix(v, python+".")) {
			python = v
		}
	}
	if tools["python"] && python == "" {
		var err error
		if python, err = projectPython(root); err != nil {
			return environment{}, nil, err
		}
	}
	if python != "" || tools["python"] {
		want["python"] = cmp.Or(python, "3") + ".*"
		if strings.Count(python, ".") == 2 {
			want["python"] = python
		} else if out, err := exec.CommandContext(ctx, "python"+cmp.Or(python, "3"), "--version").Output(); err == nil {
			want["python"] = toolVersion.FindString(strings.TrimPrefix(string(out), "Python "))
			if minor := pythonMinor.FindString(want["python"]); python == "" && minor != "" {
				want["python"] = minor + ".*" // any Python 3 will do
			}
		}
	}
	type workspace struct {
		Name      string   `toml:"name"`
		Channels  []string `toml:"channels"`
		Platforms []string `toml:"platforms"`
	}
	manifest, err := toml.Marshal(struct {
		Workspace    workspace         `toml:"workspace"`
		Dependencies map[string]string `toml:"dependencies"`
	}{workspace{"tools", []string{"conda-forge"}, []string{"linux-64", "linux-aarch64", "osx-arm64"}}, want})
	if err != nil {
		return environment{}, nil, err
	}
	lock, err := lockTools(ctx, manifest)
	if err != nil {
		return environment{}, nil, err
	}
	var names []string
	for _, pkg := range slices.Sorted(maps.Keys(want)) {
		names = append(names, pkg+" "+strings.TrimSuffix(want[pkg], ".*"))
	}
	return environment{Backend: "pixi", LockFile: "pixi.lock", Files: map[string][]byte{"pixi.toml": manifest, "pixi.lock": lock}}, names, nil
}

// series keeps the part of a version within which releases stay compatible.
func series(version string) string {
	parts := strings.Split(version, ".")
	switch {
	case version == "":
		return "*"
	case len(parts) > 1 && (parts[0] == "0" || parts[0] == "1"):
		return parts[0] + "." + parts[1] + ".*"
	}
	return parts[0] + ".*"
}

// lockTools solves a manifest once and keeps the answer, so later runs use
// the same tools and the workers' prepared copy of them.
func lockTools(ctx context.Context, manifest []byte) ([]byte, error) {
	cache, err := os.UserCacheDir()
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(cache, "myce", "tools")
	kept := filepath.Join(dir, fmt.Sprintf("%x.lock", sha256.Sum256(manifest)))
	if lock, err := os.ReadFile(kept); err == nil {
		return lock, nil
	}
	if _, err := exec.LookPath("pixi"); err != nil {
		return nil, errors.New("this project uses tools the workers may not have. Install pixi here so Mycelium can lock them, or commit a pixi.toml and pixi.lock that list them, or add --lock none before -- to use only the worker's own tools")
	}
	work, err := os.MkdirTemp("", "myce-tools-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	if err := os.WriteFile(filepath.Join(work, "pixi.toml"), manifest, 0600); err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, "pixi", "lock", "--manifest-path", filepath.Join(work, "pixi.toml"))
	cmd.Dir = work
	if out, err := cmd.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("cannot lock the project's tools, commit a pixi.toml and pixi.lock that list them: %s", strings.TrimSpace(string(out)))
	}
	lock, err := os.ReadFile(filepath.Join(work, "pixi.lock"))
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	return lock, localfs.PublishTemp(kept, ".lock-", func(f *os.File) error {
		_, err := f.Write(lock)
		return err
	}, os.Rename)
}

// lockTargets are the machine kinds a Pixi manifest was solved for.
func lockTargets(manifest []byte) []target {
	var m struct {
		Workspace, Project struct{ Platforms []string }
	}
	if toml.Unmarshal(manifest, &m) != nil {
		return nil
	}
	var out []target
	for _, p := range append(m.Workspace.Platforms, m.Project.Platforms...) {
		if t, ok := map[string]target{"linux-64": {OS: "linux", Arch: "amd64"}, "linux-aarch64": {OS: "linux", Arch: "arm64"},
			"osx-arm64": {OS: "darwin", Arch: "arm64"}, "osx-64": {OS: "darwin", Arch: "amd64"}}[p]; ok {
			out = append(out, t)
		}
	}
	return out
}

// suite is how a command gets its tools: the project's own lock, or one
// generated from the tools its source names.
type suite struct {
	command     []string
	lock        string
	environment environment
	targets     []target
	supplied    []string // generated tools, nil when the project declares its own
	undeclared  []string // tools the source names that the project's own lock leaves out
	git         bool
}

func suiteEnvironment(ctx context.Context, root, tree string, command, scripts []string, chosen, lock string) (suite, error) {
	s := suite{command: command, lock: lock}
	tools, err := mentionedTools(ctx, root, tree, command, scripts)
	if err != nil {
		return s, err
	}
	s.git = tools["git"]
	if s.lock == "uv.lock" {
		// A missing lock is refused with its remedy when the lock is read.
		if data, err := os.ReadFile(filepath.Join(root, "uv.lock")); err == nil && uvOwns(command, data) {
			if command[0] != "uv" {
				s.command = append([]string{"uv", "run", "--frozen", "--"}, command...)
				tools["uv"] = true
			}
			s.lock = ""
		}
	}
	if s.lock == "" && chosen != "none" {
		if s.lock, err = toolLock(ctx, root, tree, command); err != nil {
			return s, err
		}
		if s.lock == "" {
			s.environment, s.supplied, err = generatedTools(ctx, root, tools)
			return s, err
		}
		s.environment = environment{Backend: "pixi", LockFile: s.lock}
		if path.Dir(s.lock) != "." {
			s.lock = "" // init only detects a lock in the root
		}
	}
	if file := s.environment.LockFile; file != "" || path.Base(s.lock) == "pixi.lock" {
		manifest, err := os.ReadFile(filepath.Join(root, filepath.Dir(cmp.Or(file, s.lock)), "pixi.toml"))
		if err != nil {
			return s, err
		}
		s.targets = lockTargets(manifest)
		var declared struct {
			Dependencies map[string]any
			Target       map[string]struct{ Dependencies map[string]any }
			Feature      map[string]struct{ Dependencies map[string]any }
		}
		if err := toml.Unmarshal(manifest, &declared); err != nil {
			return s, err
		}
		for _, group := range []map[string]struct{ Dependencies map[string]any }{declared.Target, declared.Feature} {
			for _, g := range group {
				for name := range g.Dependencies {
					if declared.Dependencies == nil {
						declared.Dependencies = map[string]any{}
					}
					declared.Dependencies[name] = true
				}
			}
		}
		for _, tool := range slices.Sorted(maps.Keys(tools)) {
			pkg := packages[tool]
			if _, err := exec.LookPath(tool); err != nil || pkg == "" || declared.Dependencies[pkg] != nil {
				continue
			}
			s.undeclared = append(s.undeclared, tool+" (package "+pkg+")")
		}
	}
	return s, nil
}

// adapterProject keeps a plain command under the name the project's saved
// entries use, so its history, share and policy stay together.
func adapterProject(root string) string {
	var a struct {
		Project string `yaml:"project"`
	}
	data, err := os.ReadFile(filepath.Join(root, ".mycelium", "adapter.yaml"))
	if err != nil || yaml.Unmarshal(data, &a) != nil {
		return ""
	}
	return a.Project
}

// uvOwns reports that uv must build the environment inside the job, because
// the prepared one would lack what uv installs by default: development
// groups, the project itself, or packages named on the command line.
func uvOwns(command []string, lock []byte) bool {
	var l struct {
		Package []struct {
			Source struct{ Virtual string }
			Groups struct{ Dev []struct{} } `toml:"dev-dependencies"`
		}
	}
	if toml.Unmarshal(lock, &l) != nil {
		return false // the lock check names the fault
	}
	noDev := false
	if command[0] == "uv" {
		args := command[1:]
		if len(args) == 0 || args[0] != "run" {
			return true
		}
		for args = args[1:]; len(args) > 0 && slices.Contains([]string{"--no-dev", "--frozen", "--locked", "--"}, args[0]); args = args[1:] {
			noDev = noDev || args[0] == "--no-dev"
		}
		if len(args) > 0 && strings.HasPrefix(args[0], "-") && args[0] != "-m" && args[0] != "--module" {
			return true
		}
		if family, _ := commandRuntime(args0(args)); family != "python" && !strings.HasPrefix(args0(args), "-") && !strings.HasSuffix(args0(args), ".py") {
			return true
		}
	}
	for _, p := range l.Package {
		if p.Source.Virtual == "." {
			return !noDev && len(p.Groups.Dev) != 0
		}
	}
	return true
}

func args0(args []string) string {
	if len(args) == 0 {
		return ""
	}
	return args[0]
}

// gitCheckout turns the staged files back into a repository, for suites that
// ask Git for their root or their files. Its own global settings cover a job
// account that doesn't own the staged folder, and tests that commit. Inputs stay
// untracked, as they are in the caller's checkout.
func gitCheckout(command, inputs []string) []string {
	var untracked strings.Builder
	for _, name := range inputs {
		untracked.WriteString(" ':(exclude,literal)" + strings.ReplaceAll(name, "'", `'\''`) + "'")
	}
	return append([]string{"sh", "-c", fmt.Sprintf(gitCheckoutScript, untracked.String()), "myce-git"}, command...)
}

// /usr/bin/git on a Mac is a launcher that takes seconds to find the real one,
// once for every job.
const findGit = `myce_git=git
for myce_dir in /Library/Developer/CommandLineTools /Applications/Xcode.app/Contents/Developer; do
	[ ! -x "$myce_dir/usr/bin/git" ] || { myce_git=$myce_dir/usr/bin/git; break; }
done
`

const gitCheckoutScript = findGit + `export GIT_CONFIG_GLOBAL="${TMPDIR:-/tmp}/myce-gitconfig"
printf '[safe]\n\tdirectory = *\n[user]\n\tname = mycelium\n\temail = mycelium@localhost\n[init]\n\tdefaultBranch = main\n' > "$GIT_CONFIG_GLOBAL" &&
"$myce_git" init -q . && "$myce_git" add -A -f -- . ':(exclude).myce-*'%s && "$myce_git" commit -q --allow-empty -m 'Submitted working tree' && exec "$@"`

var variable = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*=`)
var credentialVariable = regexp.MustCompile(`(?i)(token|secret|passw|api_?key|credential)[^=]*=.`)

// leadingVariables splits NAME=value words off the front of a command, as a
// shell would. The caller's own environment is never sent.
func leadingVariables(command []string) (map[string]string, []string, error) {
	var values map[string]string
	for len(command) > 0 && variable.MatchString(command[0]) {
		name, value, _ := strings.Cut(command[0], "=")
		if credentialVariable.MatchString(command[0]) {
			return nil, nil, fmt.Errorf("%s looks like a credential, and those stay on this machine", name)
		}
		if values == nil {
			values = map[string]string{}
		}
		values[name] = value
		command = command[1:]
	}
	return values, command, nil
}

// narrowTargets keeps the machine kinds that match a requested system.
func narrowTargets(targets []target, system string) ([]target, error) {
	if system == "" {
		return targets, nil
	}
	name, arch, _ := strings.Cut(system, "/")
	goos := map[string]string{"macos": "darwin", "linux": "linux"}[name]
	if goos == "" || arch != "" && arch != "arm64" && arch != "amd64" {
		return nil, errors.New("--os must be macos or linux, optionally with /arm64 or /amd64")
	}
	if len(targets) == 0 {
		return []target{{OS: goos, Arch: arch}}, nil
	}
	var out []target
	for _, t := range targets {
		if t.OS == goos && (arch == "" || t.Arch == arch) {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("the project's pixi.toml doesn't list a %s platform", system)
	}
	return out, nil
}
