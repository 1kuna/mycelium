package author

import (
	"archive/tar"
	"bytes"
	"cmp"
	"context"
	"debug/elf"
	"debug/macho"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

// Use the same resource grammar and placement rules as a project entry.
func (cmd PortableOptions) applyNeeds(e *entry) error {
	if cmd.Needs != "" {
		type requirements struct {
			Needs needs      `yaml:",inline"`
			Disk  *diskNeeds `yaml:"disk"`
		}
		var resources *requirements
		if err := strict([]byte(cmd.Needs), &resources); err != nil {
			return fmt.Errorf("--needs: %w", err)
		}
		if resources == nil {
			return errors.New("--needs requires a resource map")
		}
		e.Needs, e.Disk = resources.Needs, resources.Disk
	}
	n := &e.Needs
	if cmd.CPU != 0 {
		if n.CPUCores != 0 && n.CPUCores != cmd.CPU {
			return errors.New("--cpu conflicts with needs.cpu_cores")
		}
		n.CPUCores = cmd.CPU
	}
	if cmd.GPU != "" {
		if !n.Platform.zero() {
			return errors.New("choose either --gpu or needs.platform")
		}
		n.Platform.Required = []string{cmd.GPU}
	}
	if n.GPU != nil && len(n.GPU.Devices) != 0 {
		return errors.New("declare supported platforms and memory, or use an adapter for a reasoned device pin")
	}
	*cmd.Discovery = Discovery{platformDeclared: !n.Platform.zero(), preview: cmd.Resolve}
	cmd.Discovery.Observed.Tools = slices.Clone(n.Tools)
	return nil
}

// Discovery stays on the submitter. Report names from the approved snapshot,
// never inferred contents, environment values or local input paths.
type Discovery struct {
	dir              string
	loose            bool
	platformDeclared bool
	preview          bool
	localReferences  []string
	tool             string
	detectedLock     string
	suite            suite
	trial            []string // the first trial's arguments, inspected with the shared command
	returns          bool
	keep, makes      []string
	outputs          []string // explicit outputs and inferred paths protected from omission
	Named            []string `json:"-"` // sent because the command names them
	Notes            []string `json:"-"`
	Observed         struct {
		Sent
		SourceFiles int      `json:"source_files"`
		Files       []string `json:"command_files,omitempty"`
		Inputs      []string `json:"inputs,omitempty"`
		Locks       []string `json:"environment_files,omitempty"`
		UnusedLocks []string `json:"unused_environment_files,omitempty"`
		Tools       []string `json:"declared_tools,omitempty"`
	} `json:"observed"`
	Inferred struct {
		Supplied      []string            `json:"supplied_tools,omitempty"`
		Tools         []string            `json:"tools,omitempty"`
		Imports       []string            `json:"imports,omitempty"`
		UnstagedReads []string            `json:"unstaged_reads,omitempty"`
		Build         []string            `json:"native_build,omitempty"`
		Builds        map[string][]string `json:"native_builds,omitempty"`
		Network       bool                `json:"network,omitempty"`
		Partial       bool                `json:"partial,omitempty"`
	} `json:"inferred"`
}

func (d *Discovery) keepLocal(root, local, dest string, inputs map[string]string) error {
	info, err := os.Stat(local)
	if err != nil {
		return errors.New("cannot identify reference")
	}
	for name, file := range inputs {
		input, err := os.Stat(under(root, file))
		if dest == name || err == nil && os.SameFile(info, input) {
			return errors.New("keep reference files and expected output paths separate from --input")
		}
	}
	project, rootErr := filepath.EvalSymlinks(root)
	file, fileErr := filepath.EvalSymlinks(local)
	if rootErr != nil || fileErr != nil {
		return errors.New("cannot identify reference")
	}
	if holdsCredential(filepath.ToSlash(file), file) {
		return errors.New("keep credentials local, choose a different reference")
	}
	if rel, err := filepath.Rel(project, file); err == nil && filepath.IsLocal(rel) {
		d.localReferences = append(d.localReferences, filepath.ToSlash(rel))
	}
	return nil
}

// Locks participate in the submission key, before the full archive exists.
// Read only a committed header, without following a checkout symlink. The
// archive check below also covers an export substitution or a moving HEAD.
func commandTool(ctx context.Context, root, tree, command string) string {
	if !strings.Contains(command, "/") {
		return command
	}
	name := strings.TrimPrefix(command, "./")
	if !inputName(name) || credentialFile(name) {
		return ""
	}
	cmd := git(offline(ctx), root, "cat-file", "blob", tree+":"+name)
	out, err := cmd.StdoutPipe()
	if err != nil || cmd.Start() != nil {
		return ""
	}
	// Closing after the header can give Git a broken pipe on a large binary.
	header, err := io.ReadAll(io.LimitReader(out, 256))
	out.Close()
	cmd.Wait()
	if err != nil {
		return ""
	}
	return scriptTool(header)
}

func scriptTool(data []byte) string {
	if !bytes.HasPrefix(data, []byte("#!")) {
		return ""
	}
	line, _, _ := bytes.Cut(data[2:], []byte{'\n'})
	fields := strings.Fields(string(line))
	if len(fields) > 0 && path.Base(fields[0]) == "env" {
		fields = fields[1:]
		if len(fields) > 0 && fields[0] == "-S" {
			fields = fields[1:]
		} else if len(fields) > 1 {
			return "" // Linux passes the whole remainder to env as one argument.
		}
	}
	if len(fields) == 0 || strings.HasPrefix(fields[0], "-") || strings.ContainsAny(fields[0], "='$\"\\") {
		return ""
	}
	return fields[0]
}

var python3Minor = regexp.MustCompile(`^python3\.(0|[1-9][0-9]*)$`)

// Use the same interpreter identity for locks, script discovery and uv.
// A versioned command chooses the interpreter, without rewriting argv.
func commandRuntime(tool string) (family, python string) {
	if tool == "python3" {
		return "python", ""
	}
	if python3Minor.MatchString(tool) {
		return "python", strings.TrimPrefix(tool, "python")
	}
	return tool, ""
}

// lockedBy names tools that belong to one language's lock. It never says
// the lock installs them, see provided.
var lockedBy = map[string]string{
	"pytest": "python", "py.test": "python", "torchrun": "python",
	"npm": "node", "npx": "node", "tsx": "node", "ts-node": "node",
}

// These run project code in any language.
var launchers = []string{"sh", "bash", "dash", "zsh", "ksh", "env", "make", "just"}

// commandLock picks the project lock for a command. A tool with no known
// language keeps to uv.lock or pixi.lock, and unused lists the rest.
func commandLock(ctx context.Context, root, tree, tool string) (lock string, unused []string, err error) {
	exists := func(file string) bool {
		_, err := os.Lstat(filepath.Join(root, file))
		return err == nil
	}
	// Only files Git tracks or would add can reach the job. An ignored lock must not
	// block a command that ran without it. Interpreters still refuse one.
	names, err := git(offline(ctx), root, "ls-tree", "--name-only", tree, "--",
		"package-lock.json", "pylock.toml", "requirements.txt").Output()
	if err != nil {
		return "", nil, errors.New("cannot read the committed files, commit the project first")
	}
	committed := strings.Fields(string(names))
	has := func(file string) bool { return slices.Contains(committed, file) }
	family, _ := commandRuntime(path.Base(tool))
	if family == "python" || family == "node" || tool == "npm" || tool == "npx" {
		has = exists
	}
	if name := lockedBy[tool]; name != "" {
		family = name
	}
	npm, uv, pixi := has("package-lock.json"), exists("uv.lock"), exists("pixi.lock")
	var python string
	for _, file := range []string{"requirements.txt", "pylock.toml"} {
		if has(file) {
			python = file
		}
	}
	choose := func(a, b string) error {
		return fmt.Errorf("cannot tell whether %s needs %s or %s, add --lock %s, --lock %s or --lock none before --",
			path.Base(tool), a, b, a, b)
	}
	launcher := slices.Contains(launchers, path.Base(tool))
	// An unversioned requirements file cannot supply a general launcher.
	// Python and explicitly selected environments still require a version.
	if launcher && python == "requirements.txt" && !uv && !pixi {
		if version, err := projectPython(root); err == nil && version == "" {
			unused = append(unused, python)
			python = ""
		}
	}
	switch {
	case npm && family == "node":
		return "package-lock.json", nil, nil
	case uv && tool == "uv":
		return "uv.lock", nil, nil
	case pixi && tool == "pixi":
		return "pixi.lock", nil, nil
	case uv && pixi:
		return "", nil, choose("uv.lock", "pixi.lock")
	case uv:
		lock = "uv.lock"
	case pixi:
		lock = "pixi.lock"
	case family == "python":
		lock = python
	case launcher && npm && python != "":
		return "", nil, choose(python, "package-lock.json")
	case launcher && npm:
		lock = "package-lock.json"
	case launcher:
		lock = python
	}
	if tool != "" && family != "python" && family != "node" {
		if python != "" && lock == "" {
			unused = append(unused, python)
		}
		if npm && lock != "package-lock.json" {
			unused = append(unused, "package-lock.json")
		}
	}
	return lock, unused, nil
}

// Distributions that install a command in every version matched here.
var pythonCommands = map[string]*regexp.Regexp{
	"pytest":   regexp.MustCompile(`^pytest==([3-9]|[1-9][0-9])(\.|$)`),
	"py.test":  regexp.MustCompile(`^pytest==([3-9]|[1-9][0-9])(\.|$)`),
	"torchrun": regexp.MustCompile(`^torch==([2-9]|[1-9][0-9])(\.|$)`),
}

// A pin without an environment marker, so every worker installs it.
var requirementPin = regexp.MustCompile(`(?m)^([a-zA-Z0-9._-]+)(?:\[[^\]\n]*\])?==([0-9][^\s;,*]*)(?:[ \t]+--hash=\S+)*[ \t]*(?:[ \t]#.*)?\r?$`)

// provided reports whether the frozen lock is known to install the tool.
// Without that evidence the worker must supply it. A uv.lock command never
// required one, and changing that would change its key. Of the tools a
// pixi.lock may install, only those with a known package can be missing.
func provided(e environment, tool string, on []target) bool {
	family, _ := commandRuntime(tool)
	file := path.Base(filepath.ToSlash(e.LockFile))
	switch file {
	case "uv.lock":
		return true
	case "pixi.lock":
		// Every worker has a python3.
		return packages[tool] == "" || tool == "python3" || pixiInstalls(e.Files[file], packages[tool], on)
	case "package-lock.json":
		return family == "node" || tool == "npm" || tool == "npx" || npmBin(e.Files[file], tool)
	case "pylock.toml", "requirements.txt":
		if family == "python" {
			return true
		}
	default:
		return false
	}
	pin := pythonCommands[tool]
	if pin == nil {
		return false
	}
	if file == "requirements.txt" {
		text := regexp.MustCompile(`\\\r?\n`).ReplaceAll(e.Files[file], []byte(" "))
		return slices.ContainsFunc(requirementPin.FindAllSubmatch(text, -1), func(m [][]byte) bool {
			return pin.MatchString(strings.ToLower(string(m[1])) + "==" + string(m[2]))
		})
	}
	var lock struct {
		Packages []struct{ Name, Version, Marker string }
	}
	if toml.Unmarshal(e.Files[file], &lock) != nil {
		return false
	}
	for _, pkg := range lock.Packages {
		if pkg.Marker == "" && pin.MatchString(pkg.Name+"=="+pkg.Version) {
			return true
		}
	}
	return false
}

var condaPackage = regexp.MustCompile(`^(.+)-[^-]+-[^-]+\.(?:conda|tar\.bz2)$`)

// pixiInstalls reports that the default environment, the one a command gets,
// has the package on every platform in the lock that the job can use. A lock can
// have several for one kind of machine, and any of them may be the one installed.
func pixiInstalls(lock []byte, pkg string, on []target) bool {
	var l struct {
		Platforms    []struct{ Name, Subdir string }
		Environments map[string]struct {
			Packages map[string][]struct{ Conda, Pypi string }
		}
	}
	if yaml.Unmarshal(lock, &l) != nil {
		return false
	}
	covered := 0
	for platform, packages := range l.Environments["default"].Packages {
		for _, p := range l.Platforms {
			if p.Name == platform && p.Subdir != "" {
				platform = p.Subdir
			}
		}
		is, ok := pixiPlatforms[platform]
		if !ok || len(on) > 0 && !slices.ContainsFunc(on, func(t target) bool {
			return (t.OS == "" || t.OS == is.OS) && (t.Arch == "" || t.Arch == is.Arch)
		}) {
			continue
		}
		covered++
		if !slices.ContainsFunc(packages, func(p struct{ Conda, Pypi string }) bool {
			if m := condaPackage.FindStringSubmatch(path.Base(p.Conda)); m != nil {
				return m[1] == strings.TrimSuffix(pkg, "-cgo") || m[1] == pkg
			}
			// These wheels hold the program itself.
			name, _, _ := strings.Cut(path.Base(p.Pypi), "-")
			return name == pkg && slices.Contains([]string{"uv", "cmake", "ninja"}, name)
		}) {
			return false
		}
	}
	return covered > 0
}

// npm links the bin entries of top-level packages. Packages it may skip on
// some workers prove nothing.
func npmBin(data []byte, tool string) bool {
	var lock struct {
		Packages map[string]json.RawMessage `json:"packages"`
	}
	if json.Unmarshal(data, &lock) != nil {
		return false
	}
	for name, raw := range lock.Packages {
		if !strings.HasPrefix(name, "node_modules/") || strings.LastIndex(name, "node_modules/") != 0 {
			continue
		}
		var pkg struct {
			Bin                   map[string]string
			OS, CPU, Libc         []string
			Optional, DevOptional bool
		}
		if json.Unmarshal(raw, &pkg) == nil && pkg.Bin[tool] != "" && !pkg.Optional && !pkg.DevOptional &&
			len(pkg.OS)+len(pkg.CPU)+len(pkg.Libc) == 0 {
			return true
		}
	}
	return false
}

// credentialFile reports a name that says the file is a credential.
func credentialFile(name string) bool {
	name = strings.ToLower(name)
	base := path.Base(name)
	switch base {
	case ".env", "id_rsa", "id_ed25519", "id_ecdsa", ".git-credentials", "credentials.json":
		return true
	}
	if myceConfig(name) || strings.HasSuffix(name, ".aws/credentials") {
		return true
	}
	return strings.HasPrefix(base, ".env.") && base != ".env.example" && base != ".env.sample"
}

// These hold settings, and sometimes a secret among them.
var settingsFile = regexp.MustCompile(`(?i)(^|/)(\.npmrc|\.pypirc|\.netrc|auth\.json|\.kube/config|\.docker/config\.json)$`)

var secretValue = regexp.MustCompile(`(?i)(?:_auth|"auth"|"key"|"access"|"refresh"|auth_?token|token|passw(?:or)?d|secret|api[-_]?key|key-data|private_?key)["']?[ \t]*[=:][ \t]*["']?([^\s"',}]+)|\bpassword[ \t]+([^\s=:]+)|://[^/\s:@]*:([^/\s@]+)@`)
var notSecret = regexp.MustCompile(`^(\$\{?\w+\??\}?|[{\[].*|true|false|null)$`)

// secretSetting finds a password or token that is written out, not one taken
// from a variable.
func secretSetting(data []byte) bool {
	for _, m := range secretValue.FindAllSubmatch(data, -1) {
		if !notSecret.Match(bytes.Join(m[1:], nil)) {
			return true
		}
	}
	return bytes.Contains(data, []byte("PRIVATE KEY-----"))
}

// holdsCredential reports a local file that must stay here, by its name in
// the project or its content.
func holdsCredential(name, file string) bool {
	if credentialFile(name) {
		return true
	}
	if !settingsFile.MatchString(name) {
		return false
	}
	f, err := openRegular(file)
	if err != nil {
		return true
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxDocument))
	return err != nil || secretSetting(data)
}

var credentialArg = regexp.MustCompile(`(?i)(^|[[:space:]])--?(password|token|api[-_]key|access[-_]token|secret)(=|[[:space:]]|$)|://[^/[:space:]]+@|[?&](signature|token|key|x-amz-signature)=|authorization:\s*(bearer|basic)\s`)

func checkCredentialArgs(cmd []string) error {
	token := os.Getenv(contract.EnvToken)
	for _, arg := range cmd {
		if credentialArg.MatchString(arg) || token != "" && strings.Contains(arg, token) {
			return errors.New("keep credentials local, use a project service or stage the authorized data with --input")
		}
	}
	return nil
}

var pythonImport = regexp.MustCompile(`(?m)^[\t ]*(?:from[\t ]+([.A-Za-z_0-9]+)[\t ]+)?import[\t ]+([^;\r\n#]+)`)
var pythonName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*`)
var pythonModule = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$`)

// Only report literal package roots. Relative imports, URLs, subpaths and
// JavaScript expressions can contain private data.
var nodeImport = regexp.MustCompile(`(?m)(?:^|[;=])\s*(?:(?:await\s+)?(require|import)\s*\(\s*|import\s*|(?:import|export)\s+[^'";]+?\bfrom\s*)['"]([^'"\\\r\n]+)['"]`)
var nodePackage = regexp.MustCompile(`^((?:node:|@[a-zA-Z0-9._-]+/)?[a-zA-Z0-9][a-zA-Z0-9._-]*)(?:/|$)`)

func nodeDependency(imports map[string]bool, specifier string) {
	if pkg := nodePackage.FindStringSubmatch(specifier); pkg != nil {
		imports[pkg[1]] = true
	}
}

// Stop on eval, test, stdin or unfamiliar options. Their arguments need
// not be file names, and discovery never invokes the local Node runtime.
func (t *scriptTree) nodeSources(args []string, d *Discovery) ([]string, error) {
	var entries, requires []string
options:
	for len(args) > 0 {
		arg := args[0]
		args = args[1:]
		if arg == "--" && len(args) > 0 || !strings.HasPrefix(arg, "-") {
			if arg == "--" {
				arg = args[0]
			}
			if arg == "-" || arg == "" {
				break
			}
			file, err := t.nodeEntry(d.projectPath(arg))
			if err != nil {
				return nil, err
			}
			entries = append(entries, file)
			break
		}
		flag, value, attached := strings.Cut(arg, "=")
		switch flag {
		case "--enable-source-maps", "--no-warnings", "--trace-warnings", "--trace-deprecation", "--no-deprecation":
			continue
		case "--conditions", "-C", "--max-old-space-size":
			if !attached && len(args) > 0 {
				args = args[1:]
			}
		case "-r", "--require", "--import", "--loader", "--experimental-loader":
			if !attached && len(args) > 0 {
				value, args = args[0], args[1:]
			}
			if !strings.HasPrefix(value, "./") && !strings.HasPrefix(value, "../") {
				nodeDependency(t.imports, value)
				continue
			}
			if flag == "-r" || flag == "--require" {
				requires = append(requires, value)
				continue
			}
			if strings.ContainsAny(value, "%?#") {
				d.Inferred.Partial = true
				continue // ESM URL, not a literal path
			}
			file := path.Clean(value)
			if !t.present(file) {
				return nil, fmt.Errorf("Node preload %s missing from frozen source, check Git export rules", file)
			}
			entries = append(entries, file)
		default:
			break options
		}
	}
	// Reserve the entry's lookup first. Running out of metadata budget is
	// not evidence that a preload is missing.
	for _, value := range requires {
		file, err := t.nodeEntry(value)
		if errors.Is(err, errNodeBudget) {
			d.Inferred.Partial = true
			continue
		}
		if err != nil {
			return nil, err
		}
		entries = append(entries, file)
	}
	return entries, nil
}

var errNodeBudget = errors.New("Node package metadata exceeds the discovery limit, invoke the script directly")

func (t *scriptTree) nodeMain(manifest string) (string, error) {
	if main, ok := t.mains[manifest]; ok {
		return main, nil
	}
	var pkg struct {
		Main string `json:"main"`
	}
	src, ok := t.index[manifest]
	if !ok {
		return "", fmt.Errorf("cannot resolve %s, invoke the Node script directly", manifest)
	}
	if src.size > t.remaining {
		return "", errNodeBudget
	}
	t.remaining -= src.size
	data, err := src.read(t.archive, src.size)
	if err != nil || json.Unmarshal(data, &pkg) != nil || path.IsAbs(pkg.Main) {
		return "", fmt.Errorf("cannot resolve %s, invoke the Node script directly", manifest)
	}
	if t.mains == nil {
		t.mains = make(map[string]string)
	}
	t.mains[manifest] = pkg.Main
	return pkg.Main, nil
}

// A package manifest can survive export-ignore while its main script is
// omitted. Read the frozen manifest only for a directory invocation.
func (t *scriptTree) nodeEntry(name string) (string, error) {
	find := func(base string, suffixes ...string) string {
		for _, suffix := range suffixes {
			file := base + suffix
			if t.present(file) {
				return file
			}
		}
		return ""
	}
	dir := path.Clean(strings.ReplaceAll(name, "\\", "/"))
	if dir != "." && !strings.HasSuffix(name, "/") {
		if file := find(dir, "", ".js", ".json", ".node"); file != "" {
			return file, nil
		}
	}
	index := func(base string) string {
		return find(path.Join(base, "index"), ".js", ".json", ".node")
	}
	if manifest := path.Join(dir, "package.json"); t.files[manifest] {
		main, err := t.nodeMain(manifest)
		if err != nil {
			return "", err
		}
		if main != "" {
			base := path.Join(dir, main)
			if file := find(base, "", ".js", ".json", ".node"); file != "" {
				return file, nil
			}
			if file := index(base); file != "" {
				return file, nil
			}
		}
	}
	// Node still tries the package's own index if a declared main is missing.
	if file := index(dir); file != "" {
		return file, nil
	}
	return "", fmt.Errorf("Node entry for %s missing from frozen source, check package.json and Git export rules", dir)
}

// Installed modules can come from the environment. For project modules,
// check the committed tree so export-ignore cannot hide a missing entry.
func (pl *plan) moduleFile(ctx context.Context, module string, present func(string) bool) (string, error) {
	base := pl.discovery.projectPath(strings.ReplaceAll(module, ".", "/"))
	script, main, init := base+".py", base+"/__main__.py", base+"/__init__.py"
	files, err := git(ctx, pl.root, "--literal-pathspecs", "ls-tree", "--name-only", "-z", pl.Source.Git,
		"--", script, main, init).Output()
	if err != nil {
		return "", errors.New("cannot identify the committed Python module")
	}
	names := strings.Split(string(files), "\x00")
	// An ordinary package wins over a sibling module. A namespace
	// directory without __init__.py loses to that module.
	if slices.Contains(names, init) && !present(init) {
		return "", fmt.Errorf("%s missing from frozen source, check Python package export rules", init)
	}
	if present(init) {
		return main, nil
	}
	if slices.Contains(names, script) || present(script) {
		return script, nil
	}
	if slices.Contains(names, main) || present(main) {
		return main, nil
	}
	return "", nil
}

// Stop at the interpreter entry point. Later arguments belong to the
// program, and an unknown switch might consume the next argument.
func (pl *plan) pythonSource(ctx context.Context, args []string, tree *scriptTree) (string, error) {
	local := true
	for len(args) > 0 {
		arg := args[0]
		args = args[1:]
		if !strings.HasPrefix(arg, "-") || arg == "--" && len(args) > 0 {
			if arg == "--" {
				arg = args[0]
			}
			if arg == "" || arg == "-" {
				return "", nil
			}
			file := path.Clean(strings.ReplaceAll(pl.discovery.projectPath(arg), "\\", "/"))
			main := path.Join(file, "__main__.py")
			if file == "." || strings.HasSuffix(arg, "/") || tree.present(main) {
				file = main
			}
			if local {
				tree.pythonRoot = path.Dir(file)
			}
			return file, nil
		}
		flags := arg[1:]
		opt := strings.TrimLeft(flags, "bBdEiIOPqRsStuvx")
		if strings.ContainsAny(strings.TrimSuffix(flags, opt), "IP") {
			local = false // isolated or safe-path mode omits the working directory
		}
		switch {
		case arg == "-":
			return "", nil
		case opt == "":
			continue
		case opt == "W" || opt == "X" || arg == "--check-hash-based-pycs":
			if len(args) > 0 {
				args = args[1:]
			}
		case opt[0] == 'W' || opt[0] == 'X':
			continue
		case opt[0] == 'm':
			module := opt[1:]
			if module == "" && len(args) > 0 {
				module = args[0]
			}
			if !pythonModule.MatchString(module) {
				return "", nil
			}
			tree.imports[pythonName.FindString(module)] = true
			if !local {
				return "", nil
			}
			tree.pythonRoot = pl.discovery.projectPath(".")
			return pl.moduleFile(ctx, module, tree.present)
		default:
			return "", nil
		}
	}
	return "", nil
}

var errInlineScript = errors.New("uv run cannot verify this script against uv.lock, move inline dependencies into the project and use python SCRIPT")

type uvRun struct{ script, check bool }

// uv run normally ignores an activated environment outside .venv and
// installs a second one. Use the Python we already prepared from uv.lock
// only when the command needs the same environment as the builder.
func (pl *plan) prepareUV(s *spec, files map[string]bool) (mode uvRun, err error) {
	args := s.Run.Command
	if len(args) < 2 || args[0] != "uv" || args[1] != "run" || path.Base(s.Environment.LockFile) != "uv.lock" {
		return mode, nil
	}
	// uv.toml overrides pyproject.toml, but isn't part of the worker's
	// locked environment. Even an ignored local file changes uv run.
	config := lockDir(s.Environment) + "uv.toml"
	if _, err := os.Lstat(filepath.Join(pl.root, config)); !os.IsNotExist(err) || files[config] || s.Inputs[config] != "" {
		return mode, errors.New("uv run uses uv.toml outside the locked pair, move its settings into [tool.uv] in pyproject.toml or use an adapter")
	}
	args = args[2:]
	var frozen, locked bool
	for len(args) > 0 && (args[0] == "--no-dev" || args[0] == "--frozen" || args[0] == "--locked") {
		frozen = frozen || args[0] == "--frozen"
		locked = locked || args[0] == "--locked"
		args = args[1:]
	}
	if frozen && locked {
		return mode, errors.New("uv run accepts either --frozen or --locked")
	}
	mode.check = !frozen
	if len(args) > 1 && args[0] == "--" && !strings.HasPrefix(args[1], "-") {
		args = args[1:]
	}
	var lock struct {
		Package []struct {
			Source struct{ Virtual string }
		}
	}
	if toml.Unmarshal(s.Environment.Files["uv.lock"], &lock) != nil {
		return mode, errors.New("uv run needs a valid project lock, run uv lock and commit it")
	}
	for _, p := range lock.Package {
		if p.Source.Virtual != "." {
			continue
		}
		if len(args) == 0 {
			return mode, errors.New("uv run needs a Python command")
		}
		family, version := commandRuntime(args[0])
		switch {
		case family == "python":
			if version != "" && version != s.Environment.Python {
				return mode, fmt.Errorf("uv run prepares Python %s, use uv run python or invoke %s directly", s.Environment.Python, args[0])
			}
			s.Run.Command = args
		case (args[0] == "-m" || args[0] == "--module") && len(args) > 1 && pythonModule.MatchString(args[1]):
			s.Run.Command = append([]string{"python", "-m"}, args[1:]...)
		case !strings.HasPrefix(args[0], "-") && strings.HasSuffix(args[0], ".py"):
			s.Run.Command = append([]string{"python"}, args...)
			mode.script = true
		default:
			return mode, errors.New("use uv run python SCRIPT or uv run -m MODULE with the committed dependencies, or use an adapter for other uv options")
		}
		return mode, nil
	}
	return mode, errors.New("uv run would need to install this project or workspace, use an adapter with an explicit build")
}

var uvProjectPython = regexp.MustCompile("^[0-9]+[.][0-9]+([.][0-9]+)?$")

// preparedUVProject accepts only direct commands with the same dependencies
// and interpreter as the prepared environment. Everything else still runs uv.
func (n *named) preparedUVProject(ctx context.Context, command []string, variables map[string]string) (*environment, []string) {
	if len(command) < 3 || command[0] != "uv" || command[1] != "run" {
		return nil, nil
	}
	for key := range variables {
		if strings.HasPrefix(key, "UV_") || key == "VIRTUAL_ENV" || key == "PATH" ||
			key == "HOME" || key == "XDG_CONFIG_HOME" {
			return nil, nil
		}
	}
	args := command[2:]
	var project, python string
	var locked, frozen, noDev bool
options:
	for len(args) > 0 {
		flag, value, joined := strings.Cut(args[0], "=")
		switch flag {
		case "--project", "--python":
			args = args[1:]
			if !joined {
				if len(args) == 0 {
					return nil, nil
				}
				value, args = args[0], args[1:]
			}
			if value == "" || strings.HasPrefix(value, "-") {
				return nil, nil
			}
			if flag == "--project" && project == "" {
				project = value
			} else if flag == "--python" && python == "" && uvProjectPython.MatchString(value) {
				python = value
			} else {
				return nil, nil
			}
			continue
		case "--locked", "--frozen", "--no-dev":
			if joined {
				return nil, nil
			}
			locked = locked || flag == "--locked"
			frozen = frozen || flag == "--frozen"
			noDev = noDev || flag == "--no-dev"
		case "--":
			args = args[1:]
			break options
		default:
			break options
		}
		args = args[1:]
	}
	if locked == frozen || len(args) == 0 || project == "" || !filepath.IsLocal(project) {
		return nil, nil
	}
	family, version := commandRuntime(args[0])
	if family != "python" && args[0] != "pytest" {
		return nil, nil
	}
	project = path.Join(n.dir, filepath.ToSlash(project))
	if project == "." {
		return nil, nil
	}
	lock, manifest := path.Join(project, "uv.lock"), path.Join(project, "pyproject.toml")
	for _, name := range []string{lock, manifest} {
		if !n.files[name] || n.inputs[name] != "" || n.link(name) != name {
			return nil, nil
		}
	}
	for dir := project; ; dir = path.Dir(dir) {
		config := path.Join(dir, "uv.toml")
		if _, err := os.Lstat(filepath.Join(n.root, config)); !os.IsNotExist(err) || n.inputs[config] != "" {
			return nil, nil
		}
		metadata := path.Join(dir, "pyproject.toml")
		if n.inputs[metadata] != "" || n.link(metadata) != metadata {
			return nil, nil
		}
		if dir != project && uvWorkspace(filepath.Join(n.root, metadata)) {
			return nil, nil
		}
		if dir == "." {
			break
		}
	}
	e, err := detectLock(n.root, lock, python)
	if err != nil || attachLock(e, n.root) != nil || (version != "" && version != e.Python) {
		return nil, nil
	}
	var lockedProject uvLockDocument
	if toml.Unmarshal(e.Files["uv.lock"], &lockedProject) != nil || lockedProject.Version != 1 ||
		len(lockedProject.Manifest.Members) != 0 || !lockedProject.virtual(noDev) {
		return nil, nil
	}
	recipe := contract.EnvironmentRecipe{LockFile: lock, Python: e.Python, Files: e.Files}
	if len(env.LockFindings(recipe)) != 0 || credentialArg.Match(e.Files["uv.lock"]) || credentialArg.Match(e.Files["pyproject.toml"]) {
		return nil, nil
	}
	if locked && checkUVLock(ctx, n.root, *e, python) != nil {
		return nil, nil
	}
	return e, args
}

func uvWorkspace(filename string) bool {
	data, err := readDocument(filename)
	if os.IsNotExist(err) {
		return false
	}
	var metadata struct {
		Tool struct {
			UV struct{ Workspace map[string]any }
		}
	}
	return err != nil || toml.Unmarshal(data, &metadata) != nil || metadata.Tool.UV.Workspace != nil
}

var pythonExecutable = regexp.MustCompile(`(?i)^(python|pypy|graalpy)[0-9.]*[dt]?(\.exe)?$`)

// uv searches PATH itself. Even a directory containing a trusted uv can
// link Python back into the checkout. Offer only external interpreters, in
// PATH order, resolving virtual environment links to their base Python.
func uvTools(project, dir string) (string, []string, error) {
	root, err := os.Stat(project)
	if err != nil {
		return "", nil, err
	}
	external := func(name string) string {
		if !filepath.IsAbs(name) {
			return ""
		}
		real, err := filepath.EvalSymlinks(name)
		if err != nil {
			return ""
		}
		// A link can use a different spelling on a case-insensitive disk.
		for p := real; ; p = filepath.Dir(p) {
			info, err := os.Stat(p)
			if err != nil || os.SameFile(root, info) {
				return ""
			}
			if filepath.Dir(p) == p {
				return real
			}
		}
	}
	if external(dir) == "" || strings.ContainsRune(dir, os.PathListSeparator) {
		return "", nil, errors.New("checking uv.lock needs a temporary directory outside the project usable on PATH")
	}
	executable := func(bin, name string) string {
		file, err := exec.LookPath(filepath.Join(bin, name))
		if err != nil {
			return ""
		}
		return external(file)
	}
	var uv string
	var bins []string
	for _, name := range filepath.SplitList(os.Getenv("PATH")) {
		bin := external(name)
		if bin == "" {
			continue
		}
		if uv == "" {
			uv = executable(bin, "uv")
		}
		var links string
		entries, _ := os.ReadDir(bin)
		for _, entry := range entries {
			if !pythonExecutable.MatchString(entry.Name()) {
				continue
			}
			base := executable(bin, entry.Name())
			if base == "" {
				continue
			}
			if links == "" {
				links, err = os.MkdirTemp(dir, "bin-")
				if err != nil {
					return "", nil, err
				}
				bins = append(bins, links)
			}
			if err := os.Symlink(base, filepath.Join(links, entry.Name())); err != nil {
				return "", nil, err
			}
		}
	}
	if uv == "" {
		return "", nil, errors.New("checking uv.lock needs uv on PATH outside the project, or use uv run --frozen to request the committed lock as-is")
	}
	return uv, bins, nil
}

// Only uv knows whether its lock still describes the project. Give it
// the verified pair in an empty directory, without caller credentials,
// project code, downloads, builds or a shared package cache.
func checkUVLock(ctx context.Context, root string, e environment, python string) error {
	dir, err := os.MkdirTemp("", "myce-uv-check-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	uv, bins, err := uvTools(root, dir)
	if err != nil {
		return err
	}
	for _, name := range []string{"pyproject.toml", "uv.lock"} {
		if err := os.WriteFile(filepath.Join(dir, name), e.Files[name], 0600); err != nil {
			return err
		}
	}
	args := []string{"lock", "--check", "--offline", "--no-build", "--no-cache", "--no-python-downloads", "--no-config"}
	if python != "" {
		args = append(args, "--python", python)
	}
	check := exec.CommandContext(ctx, uv, args...)
	check.Dir = dir
	check.Env = []string{"HOME=" + dir, "TMPDIR=" + dir, "GIT_ALLOW_PROTOCOL=", "PATH=" + strings.Join(bins, string(os.PathListSeparator))}
	if err := check.Run(); err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("could not verify uv.lock against pyproject.toml offline, check that Python %s is on PATH outside the project and run uv lock --check", e.Python)
	}
	return nil
}

func (d *Discovery) lockError(err error) error {
	if d == nil || d.detectedLock == "" {
		return err
	}
	return fmt.Errorf("detected %s: %w. Fix the lock. If the command needs only worker tools, use --lock none before --", d.detectedLock, err)
}

// Inspect the exact archive. Git export rules can omit a tracked file.
// Never execute the command, source the environment or contact an external
// dependency to discover a requirement.
func (pl *plan) inspect(ctx context.Context, s *spec, stage string, source manifest, files map[string]bool) error {
	d := pl.discovery
	uv, err := pl.prepareUV(s, files)
	if err != nil {
		return err
	}
	cmd := s.Run.Command
	direct := strings.ContainsAny(cmd[0], "/\\")
	tool := cmd[0]
	if direct {
		tool = path.Base(d.tool)
	}
	family, _ := commandRuntime(tool)
	node := family == "node"
	python := family == "python"
	var name string
	tree := scriptTree{files: files, inputs: s.Inputs, index: map[string]scriptRange{}, imports: map[string]bool{}, remaining: maxDocument}
	if direct {
		name = d.projectPath(cmd[0])
		python = python || strings.HasSuffix(name, ".py")
		tree.pythonRoot = path.Dir(name)
	} else if python {
		name, err = pl.pythonSource(ctx, cmd[1:], &tree)
		if err != nil {
			return err
		}
	} else if (cmd[0] == "sh" || cmd[0] == "bash") && len(cmd) > 1 && !strings.HasPrefix(cmd[1], "-") {
		name = d.projectPath(cmd[1])
	}
	if name != "" {
		name = path.Clean(strings.ReplaceAll(name, "\\", "/"))
		if input := s.Inputs[name]; uv.script && !files[name] {
			if input == "" {
				return fmt.Errorf("uv run script %s is not in the project", name)
			}
			if data, err := os.ReadFile(under(pl.root, input)); err != nil || bytes.Contains(data, []byte("# /// script")) {
				return errInlineScript
			}
		}
		if !portable(name) || direct && d.dir == "" && cmd[0] != name && cmd[0] != "./"+name {
			return errors.New("use a path inside the project or stage the file with --input")
		}
	}
	d.Observed.Inputs = slices.Sorted(maps.Keys(s.Inputs))
	args := map[string]bool{}
	for _, arg := range cmd {
		if _, value, ok := strings.Cut(arg, "="); ok && strings.HasPrefix(arg, "-") {
			arg = value
		}
		if strings.HasPrefix(arg, "https://") || strings.HasPrefix(arg, "http://") {
			d.Inferred.Network = true
		}
		args[path.Clean(d.projectPath(arg))] = true
	}
	f, done, err := openSource(stage, source)
	if err != nil {
		return err
	}
	defer done()
	tree.archive = f
	tr := tar.NewReader(f)
	var sources []string
	found := false
	for {
		h, err := pl.nextSourceFile(tr)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if _, output := s.Reference[h.Name]; output || slices.Contains(d.localReferences, h.Name) {
			return errors.New("keep reference files and expected output paths outside frozen source, use export-ignore in .gitattributes")
		}
		d.Observed.SourceFiles++
		// Record offsets before reading any lock or executable bytes.
		// Only a preview follows imports. Explicit Node entries may need
		// the frozen package manifest during submission too.
		if h.Typeflag == tar.TypeReg && (direct && h.Name == name || node && (d.preview || path.Base(h.Name) == "package.json") ||
			d.preview && python && (h.Name == name || strings.HasSuffix(h.Name, ".py"))) {
			offset, err := f.Seek(0, io.SeekCurrent)
			if err != nil {
				return err
			}
			tree.index[h.Name] = scriptRange{offset, h.Size}
		}
		if h.Name == name || args[h.Name] {
			d.Observed.Files = append(d.Observed.Files, h.Name)
		}
		dir, file := path.Split(h.Name)
		if lock, ok := s.Environment.Files[file]; ok && dir == lockDir(s.Environment) && d.suite.generated[file] == nil {
			data, err := io.ReadAll(io.LimitReader(tr, maxDocument+1))
			if err != nil || h.Typeflag != tar.TypeReg || !bytes.Equal(data, lock) {
				return fmt.Errorf("environment file %s differs from frozen source, commit the lock and check Git export rules", h.Name)
			}
			if credentialArg.Match(data) {
				return errors.New("remove embedded credentials from environment files")
			}
			d.Observed.Locks = append(d.Observed.Locks, h.Name)
		}
		if direct && h.Typeflag == tar.TypeReg && strings.HasPrefix(h.Name, name+".") {
			if _, ok := compilers[strings.TrimPrefix(h.Name, name)]; ok {
				sources = append(sources, h.Name)
			}
		}
		if h.Name != name {
			continue
		}
		found = true
		if direct && (h.Typeflag != tar.TypeReg || h.Mode&0111 == 0) {
			return fmt.Errorf("%s must be a committed executable file, or invoke its interpreter directly", name)
		}
		if !uv.script && !direct {
			continue
		}
		data, err := io.ReadAll(io.LimitReader(tr, maxDocument))
		if err != nil {
			return err
		}
		if uv.script && (h.Typeflag != tar.TypeReg || h.Size > maxDocument || bytes.Contains(data, []byte("# /// script"))) {
			return errInlineScript
		}
		if direct {
			span := tree.index[name]
			var detected spec
			if err := executableTargets(&detected, data, io.NewSectionReader(f, span.offset, span.size)); err != nil {
				return err
			}
			if len(detected.Targets) > 0 {
				if s.Targets = intersectTargets(s.Targets, detected.Targets); len(s.Targets) == 0 {
					return errors.New("executable has no build matching the requested OS and architecture")
				}
			}
			if scriptTool(data) != d.tool {
				return errors.New("interpreter differs from committed source, check Git export rules and retry")
			}
			if bytes.HasPrefix(data, []byte("#!")) {
				if d.tool == "" {
					return errors.New("invoke the script with an explicit interpreter")
				}
				if path.IsAbs(d.tool) && (family == "python" || node) && s.Environment.LockFile != "" {
					return fmt.Errorf("absolute interpreter bypasses the project lock, invoke %s %s or use #!/usr/bin/env %s", tool, name, tool)
				}
				if !provided(s.Environment, d.tool, s.Targets) {
					requireTool(s, tool)
				}
			}
		}
	}
	entries := []string{name}
	if cmd[0] == "node" {
		entries, err = tree.nodeSources(cmd[1:], d)
		if err != nil {
			return err
		}
		for _, file := range entries {
			if !portable(file) {
				return errors.New("use a path inside the project or stage the file with --input")
			}
			if files[file] {
				d.Observed.Files = append(d.Observed.Files, file)
			}
		}
		slices.Sort(d.Observed.Files)
		d.Observed.Files = slices.Compact(d.Observed.Files)
	}
	if len(d.Observed.Locks)+len(d.suite.generated) != len(s.Environment.Files) {
		return errors.New("environment files missing from frozen source, commit them and check Git export rules")
	}
	if _, input := s.Inputs[name]; name != "" && !found && (direct || !input) {
		if len(sources) == 0 || d.tool != "" {
			return fmt.Errorf("%s missing from frozen source, commit it or check Git export rules", name)
		}
		if input {
			return fmt.Errorf("ambiguous build for %s, select an implementation in the project entry", name)
		}
		if err := d.build(s, name, sources); err != nil {
			return err
		}
	}
	if d.preview && (node || python) {
		if err := tree.scan(ctx, d, entries, node); err != nil {
			return err
		}
	}
	d.Inferred.Imports = slices.Sorted(maps.Keys(tree.imports))
	d.Inferred.Tools = s.Needs.Tools[len(d.Observed.Tools):]
	// Reject local dependency paths before invoking the lock checker.
	if _, err := env.Variants(s.contract(), nil); err != nil {
		return d.lockError(err)
	}
	if uv.check {
		if err := checkUVLock(ctx, pl.root, s.Environment, ""); err != nil {
			return err
		}
	}
	if n := len(d.trial); n > 0 {
		shared := len(s.Run.Command) - n
		if shared < 1 || !slices.Equal(s.Run.Command[shared:], d.trial) {
			return errors.New("trials must share the program they start. Put it before the part that differs")
		}
		s.Run.Command = slices.Clone(s.Run.Command[:shared])
	}
	if d.dir != "" {
		s.Run.Command = append([]string{"sh", "-c", inDirectory, "myce-cd", "./" + d.dir}, s.Run.Command...)
	}
	if d.returns {
		s.Run.Command = returnFiles(s.Run.Command, d.keep, d.makes, d.outputs)
	}
	if d.suite.git {
		s.Run.Command = gitCheckout(s.Run.Command, slices.Sorted(maps.Keys(s.Inputs)))
	}
	return nil
}

func lockDir(e environment) string {
	dir, _ := path.Split(filepath.ToSlash(e.LockFile))
	return dir
}

func requireTool(s *spec, name string) {
	if !slices.Contains(s.Needs.Tools, name) {
		s.Needs.Tools = append(s.Needs.Tools, name)
	}
}

var compilers = map[string]struct {
	platform string
	command  []string
}{
	".c":        {"cpu", []string{"cc"}},
	".cc":       {"cpu", []string{"c++"}},
	".cpp":      {"cpu", []string{"c++"}},
	".go":       {"cpu", []string{"go", "build"}},
	".cu":       {"cuda", []string{"nvcc"}},
	".sycl.cpp": {"xpu", []string{"icpx", "-fsycl"}},
	".metal.mm": {"metal", []string{"clang++", "-std=c++17", "-fobjc-arc", "-framework", "Metal", "-framework", "Foundation"}},
}

func (d *Discovery) build(s *spec, name string, sources []string) error {
	type unit struct {
		suffix         string
		compiler, argv []string
	}
	units := map[string]unit{}
	for _, source := range sources {
		suffix := strings.TrimPrefix(source, name)
		c := compilers[suffix]
		if previous, exists := units[c.platform]; exists {
			return fmt.Errorf("ambiguous build for %s on %s (%s and %s), select an implementation in the project entry", name, c.platform, name+previous.suffix, source)
		}
		units[c.platform] = unit{suffix, c.command, append(slices.Clone(c.command), "-o", "./"+name, "./"+source)}
	}
	backends := slices.Sorted(maps.Keys(units))
	hardGPU := s.Needs.contract().RequiresDevice(false)
	if !d.platformDeclared && !hardGPU {
		s.Needs.Platform.Required = backends
	}
	requireTool(s, "sh")
	// A single implementation has no runtime selector. Keep its original
	// argv and tool list so retries still bind to the same submission.
	if len(backends) == 1 {
		backend := backends[0]
		u := units[backend]
		if d.platformDeclared && !s.Needs.Platform.allows(backend, false) {
			return fmt.Errorf("%s requires %s, choose a compatible platform or supply another native implementation", name+u.suffix, backend)
		}
		s.Needs.Platform = platform{Required: backends}
		requireTool(s, u.compiler[0])
		d.Inferred.Build = u.argv
		script := strings.Join(u.compiler, " ") + " -o \"$2\" \"$1\"\nshift\nexec \"$@\""
		s.Run.Command = append([]string{"sh", "-ec", script, "myce-build", "./" + name + u.suffix, "./" + name}, s.Run.Command[1:]...)
		return nil
	}
	// Keep every implementation in the command, even if the caller narrows
	// placement. A trial and the original submission have the same recipe.
	var script strings.Builder
	script.WriteString("case \"${MYCE_PLATFORM:-}\" in\n")
	d.Inferred.Builds = make(map[string][]string, len(units))
	s.Run.PlatformTools = make(map[string][]string, len(units))
	declared := s.Targets
	s.Targets = nil
	for _, backend := range backends {
		u := units[backend]
		fmt.Fprintf(&script, "%s) %s -o \"$1\" \"$1\"%s ;;\n", backend, strings.Join(u.compiler, " "), u.suffix)
		d.Inferred.Builds[backend] = u.argv
		s.Run.PlatformTools[backend] = []string{u.compiler[0]}
		if backend != "cpu" || !hardGPU {
			s.Targets = append(s.Targets, target{Platform: backend})
		}
	}
	if s.Targets = intersectTargets(declared, s.Targets); len(s.Targets) == 0 {
		return errors.New("native builds and requested targets leave no way to run this job")
	}
	script.WriteString("*) echo 'no native implementation for the awarded platform' >&2; exit 1 ;;\nesac\nexec \"$@\"")
	s.Run.Command = append([]string{"sh", "-ec", script.String(), "myce-build", "./" + name}, s.Run.Command[1:]...)
	return nil
}

// A header establishes a necessary machine kind, never proof of the
// runtime libraries, accelerator support or production parity.
func executableTargets(s *spec, header []byte, file *io.SectionReader) error {
	if bytes.HasPrefix(header, []byte("#!")) {
		return nil
	}
	unsupported := errors.New("unrecognized executable format or architecture, use an interpreter or declare native variants in an adapter")
	if len(header) < 8 {
		return unsupported
	}
	if string(header[:4]) == elf.ELFMAG {
		var linux elf.Header64
		if _, err := binary.Decode(header, binary.LittleEndian, &linux); err != nil {
			return unsupported
		}
		// 64-bit little endian, System V or Linux ABI.
		abi := elf.OSABI(header[elf.EI_OSABI])
		kind := elf.Type(linux.Type)
		if elf.Class(header[elf.EI_CLASS]) != elf.ELFCLASS64 || elf.Data(header[elf.EI_DATA]) != elf.ELFDATA2LSB ||
			(abi != elf.ELFOSABI_NONE && abi != elf.ELFOSABI_LINUX) || (kind != elf.ET_EXEC && kind != elf.ET_DYN) {
			return unsupported
		}
		t := target{OS: "linux"}
		switch elf.Machine(linux.Machine) {
		case elf.EM_X86_64:
			t.Arch = "amd64"
		case elf.EM_AARCH64:
			t.Arch = "arm64"
		default:
			return unsupported
		}
		s.Targets = []target{t}
		return nil
	}
	// Match only architectures and subtypes the inventory can express.
	// mach/machine.h defines the ALL subtypes. A plain GOARCH cannot
	// promise a specialized subtype such as x86_64h.
	arch := func(cpu macho.Cpu, sub uint32) string {
		switch {
		case cpu == macho.CpuAmd64 && sub == 3: // CPU_SUBTYPE_X86_64_ALL
			return "amd64"
		case cpu == macho.CpuArm64 && sub == 0: // CPU_SUBTYPE_ARM64_ALL
			return "arm64"
		}
		return ""
	}
	noBuild := errors.New("executable has no CPU slice the worker inventory can verify, include a generic x86_64 or arm64 Mac build")
	addMac := func(data []byte, slice *macho.FatArchHeader) error {
		var mac macho.FileHeader
		if _, err := binary.Decode(data, binary.LittleEndian, &mac); err != nil || mac.Magic != macho.Magic64 || mac.Type != macho.TypeExec {
			return unsupported
		}
		if slice != nil && (mac.Cpu != slice.Cpu || mac.SubCpu != slice.SubCpu) {
			return unsupported
		}
		t := target{OS: "darwin", Arch: arch(mac.Cpu, mac.SubCpu)}
		if t.Arch == "" {
			return noBuild
		}
		if slices.Contains(s.Targets, t) {
			return unsupported
		}
		s.Targets = append(s.Targets, t)
		return nil
	}
	if binary.BigEndian.Uint32(header) != macho.MagicFat {
		return addMac(header, nil)
	}
	// Bound the table to the inspected prefix and every slice to this
	// archive member. Read only candidate headers, never symbol tables.
	count := binary.BigEndian.Uint32(header[4:])
	tableEnd := 8 + int64(count)*int64(binary.Size(macho.FatArchHeader{}))
	if count == 0 || tableEnd > int64(len(header)) {
		return unsupported
	}
	table := bytes.NewReader(header[8:tableEnd])
	for range count {
		var slice macho.FatArchHeader
		if err := binary.Read(table, binary.BigEndian, &slice); err != nil {
			return unsupported
		}
		offset := int64(slice.Offset)
		if offset < tableEnd || slice.Size == 0 || offset+int64(slice.Size) > file.Size() {
			return unsupported
		}
		if arch(slice.Cpu, slice.SubCpu) == "" {
			continue
		}
		var data [32]byte // mach_header_64
		member := io.NewSectionReader(file, offset, int64(slice.Size))
		if _, err := member.ReadAt(data[:], 0); err != nil || addMac(data[:], &slice) != nil {
			return unsupported
		}
	}
	if len(s.Targets) == 0 {
		return noBuild
	}
	return nil
}

// A discovered build and a declared target both constrain the final route.
func intersectTargets(declared, discovered []target) []target {
	if len(declared) == 0 {
		return discovered
	}
	conflicts := func(a, b string) bool { return a != "" && b != "" && a != b }
	var compatible []target
	for _, build := range discovered {
		for _, requested := range declared {
			if conflicts(requested.OS, build.OS) || conflicts(requested.Arch, build.Arch) ||
				conflicts(requested.Platform, build.Platform) {
				continue
			}
			t := target{OS: cmp.Or(build.OS, requested.OS), Arch: cmp.Or(build.Arch, requested.Arch),
				Platform: cmp.Or(build.Platform, requested.Platform)}
			if !slices.Contains(compatible, t) {
				compatible = append(compatible, t)
			}
		}
	}
	return compatible
}

// The checkout and collection scripts operate at the root. Only the user's
// program changes directory. Pass the path as data, including spaces and quotes.
const inDirectory = `CDPATH= cd "$1" || exit; shift; exec "$@"`

func (d *Discovery) projectPath(arg string) string {
	if d == nil || d.dir == "" || path.IsAbs(arg) {
		return arg
	}
	return path.Join(d.dir, arg)
}
