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

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// packages names the conda-forge package for a tool a project may call.
// Workers aren't expected to have these. A shell, Git, make and a C compiler
// come with the machine. Plain "go" can't build C code, which the race detector
// needs, so Go is the package that can.
var packages = map[string]string{
	"uv": "uv", "uvx": "uv", "node": "nodejs", "npm": "nodejs", "npx": "nodejs", "pnpm": "pnpm", "yarn": "yarn",
	"bun": "bun", "deno": "deno", "go": "go-cgo", "cargo": "rust", "rustc": "rust", "java": "openjdk", "ruby": "ruby",
	"ffmpeg": "ffmpeg", "ffprobe": "ffmpeg", "magick": "imagemagick", "sqlite3": "sqlite", "jq": "jq", "rg": "ripgrep", "zstd": "zstd",
	"pdfinfo": "poppler", "pdftotext": "poppler", "pdftoppm": "poppler", "nginx": "nginx",
	"cmake": "cmake", "ninja": "ninja", "just": "just", "python": "python", "python3": "python",
}

// ToolPackage names the conda-forge package for a tool, or "".
func ToolPackage(tool string) string { return packages[tool] }

var toolNames = strings.Join(slices.Sorted(maps.Keys(packages)), "|") + `|python3\.[0-9]+`

// Where a shell looks for a command, or a default for one: ${PY:-python3.12}.
var shellTool = regexp.MustCompile(`(?m)(?:^|[;&|(]|\b(?:then|do|else|exec|command -v|which)[ \t]|:-)[ \t]*(?:\w+=\S*[ \t]+)*(` + toolNames + `)(?:[\s;)}"'|&]|$)`)

// Other languages look one up by name.
var whichTool = regexp.MustCompile(`which\(\s*["'](` + toolNames + `)["']`)
var pythonRequest = regexp.MustCompile(`--python[ =]+["']?(3\.[0-9]+(\.[0-9]+)?)`)

// namedTools lists the tools the command names, itself or in the scripts it
// starts. The rest of the source says nothing about this command: a tool in
// there may belong to another one. files are the project's, inputs the ones sent
// beside them. It also returns the text of the shell scripts.
func namedTools(root string, files, command []string, inputs map[string]string) (map[string]bool, string, error) {
	found := map[string]bool{}
	for _, word := range strings.Fields(strings.Join(command, " ")) {
		if packages[word] != "" || python3Minor.MatchString(word) {
			found[word] = true
		}
	}
	asked := func(text string) {
		for _, m := range pythonRequest.FindAllStringSubmatch(text, -1) {
			found["python"+m[1]] = true
		}
	}
	asked(strings.Join(command, " "))
	var read []string
	said := ""
	name := func(word string) {
		if word = path.Clean(filepath.ToSlash(word)); (inputs[word] != "" || slices.Contains(files, word)) && !slices.Contains(read, word) {
			read = append(read, word)
		}
	}
	for _, word := range command {
		name(word)
		for _, word := range shellWord.FindAllString(word, -1) { // sh -c "bash run.sh"
			name(word)
		}
	}
	for i := 0; i < len(read); i++ { // a shell script can start others
		file := under(root, cmp.Or(inputs[read[i]], read[i]))
		info, err := os.Stat(file)
		if err != nil || !info.Mode().IsRegular() || info.Size() > maxDocument {
			continue
		}
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, "", err
		}
		text, tools := string(data), whichTool
		if shellScript(read[i], text) {
			tools, said = shellTool, said+"\n"+text
			for _, word := range shellWord.FindAllString(text, -1) {
				name(word)
				_, below, _ := strings.Cut(word, "/") // $root/scripts/setup.py
				name(below)
			}
		}
		for _, m := range tools.FindAllStringSubmatch(text, -1) {
			found[m[1]] = true
		}
		asked(text)
	}
	return found, said, nil
}

func shellScript(name, text string) bool {
	tool := path.Base(scriptTool([]byte(text)))
	return slices.Contains([]string{"sh", "bash", "zsh", "dash", "ksh"}, tool) || tool == "." && slices.Contains([]string{".sh", ".bash", ".zsh"}, path.Ext(name))
}

// asksGit reports that something in the source calls Git, so the job needs a
// repository. This can only add one.
func asksGit(ctx context.Context, root, tree string) bool {
	return git(ctx, root, "grep", "-I", "-q", "-E", `["']git["']|(^|[;&|(]|then|do|exec)[[:space:]]*git[[:space:]]`, tree, "--",
		"*.py", "*.sh", "*.bash", "*.js", "*.mjs", "*.cjs", "*.ts", "*.tsx", "*.go", "*.rs", "*.rb", "*.swift", "package.json", "*Makefile", "*justfile").Run() == nil
}

// toolLock is the project's own declaration of its tools: pixi.lock in the
// root, or else the only one below the directory of the script that runs.
func toolLock(files, command []string) string {
	if slices.Contains(files, "pixi.lock") {
		return "pixi.lock"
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
		return locks[0]
	}
	return ""
}

var toolVersion = regexp.MustCompile(`\d+(\.\d+)*`)

// installed is the version of a tool on this machine.
func installed(ctx context.Context, pkg, tool string) (string, bool) {
	// npm has its own version, so ask the tool the package is named for.
	tool = cmp.Or(map[string]string{"nodejs": "node", "rust": "rustc"}[pkg], tool)
	exe, err := exec.LookPath(tool)
	if err != nil {
		return "", false
	}
	arg := "--version"
	switch pkg {
	case "go-cgo":
		arg = "version"
	case "ffmpeg", "openjdk":
		arg = "-version"
	}
	cmd := exec.CommandContext(ctx, exe, arg)
	cmd.Dir = os.TempDir() // inside the project it may turn into another version
	out, _ := cmd.CombinedOutput()
	version := string(out)
	if pkg == "zstd" { // the banner puts "64-bit" before the version
		_, version, _ = strings.Cut(version, " v")
	}
	return toolVersion.FindString(version), true
}

// generate locks the named tools for every kind of worker, at the version the
// project's own files ask for, or else at the release series this machine
// runs. A tool that is in neither is left out: the suite already runs without
// it here. dirs are the folders the command works in.
func (s *suite) generate(ctx context.Context, root string, tools map[string]bool, dirs []string, declared ...string) error {
	guessed, wanted, wider := map[string]string{}, map[string]string{}, map[string]string{}
	requests := map[string]*request{}
	python := "" // the command may name one, down to its patch release
	for _, tool := range slices.Sorted(maps.Keys(tools)) {
		if v, ok := strings.CutPrefix(tool, "python3."); ok && (python == "" || strings.HasPrefix("3."+v, python+".")) {
			python = "3." + v
		}
	}
	for _, tool := range slices.Sorted(maps.Keys(tools)) {
		pkg := packages[tool]
		if pkg == "" || guessed[pkg]+wanted[pkg] != "" || pkg == "python" && python != "" {
			continue
		}
		here, found := installed(ctx, pkg, tool)
		if r := requested(root, pkg, dirs); r != nil {
			requests[pkg] = r
			if r.exotic != "" {
				return s.refuse(requests, nil)
			}
			v, _ := parseVersion(here)
			chosen := r.choose(pkg, v)
			wanted[pkg], wider[pkg] = chosen.String(), chosen.String()
			for _, a := range r.allow {
				if a.has(chosen.lo) {
					wider[pkg] = a.String()
				}
			}
			continue
		}
		if !found && slices.Contains(declared, tool) && tool != "python3" {
			guessed[pkg] = "*"
			continue
		}
		if !found || tool == "python3" { // every worker has a Python 3
			continue
		}
		if guessed[pkg] = series(here); pkg == "python" {
			guessed[pkg] = cmp.Or(pythonMinor.FindString(here), "3") + ".*" // any Python 3 will do
		}
	}
	if python != "" && len(guessed)+len(wanted) > 0 {
		guessed["python"] = python + ".*"
		if strings.Count(python, ".") == 2 {
			guessed["python"] = python
		} else if v, ok := installed(ctx, "python", "python"+python); ok {
			guessed["python"] = v
		}
	}
	if len(guessed)+len(wanted) == 0 {
		return nil
	}
	every := generatedToolPlatforms
	merge := func(a, b map[string]string) map[string]string {
		out := maps.Clone(a)
		maps.Copy(out, b)
		return out
	}
	err := s.solve(ctx, merge(guessed, wanted), every, requests)
	if err == nil || len(wanted) == 0 {
		return err
	}
	if errors.Is(err, errNoPixi) {
		return s.refuse(requests, err)
	}
	// A later series may satisfy the project too, and what it asks for comes
	// before a guess.
	if s.solve(ctx, merge(guessed, wider), every, requests) == nil {
		return nil
	}
	left := ""
	if len(guessed) > 0 {
		left = strings.Join(slices.Sorted(maps.Keys(guessed)), ", ") + " can't be supplied with what the project asks for, so the job uses the worker's own if it has it"
	}
	if s.solve(ctx, wider, every, requests) == nil {
		s.note = left
		return nil
	}
	if s.base != nil { // the project's lock already says which machines
		return err
	}
	var some []string // kinds of machine that can still do it
	for _, platform := range every {
		if s.solve(ctx, wider, []string{platform}, requests) == nil {
			some = append(some, platform)
		}
	}
	if len(some) > 0 {
		s.note = left
		return s.solve(ctx, wider, some, requests)
	}
	return s.refuse(requests, err)
}

func (s *suite) refuse(requests map[string]*request, cause error) error {
	var asks []string
	for _, pkg := range slices.Sorted(maps.Keys(requests)) {
		asks = append(asks, fmt.Sprintf("%s asks for %s %s", requests[pkg].file, strings.TrimSuffix(pkg, "-cgo"), requests[pkg]))
	}
	text := "nothing was sent: " + strings.Join(asks, ", and ")
	if errors.Is(cause, errNoPixi) {
		return refusal(64, text+", and Mycelium needs pixi on this machine to lock that version. Install pixi, or add --lock none before -- to use the worker's own tools")
	}
	text += ", and Mycelium can't supply that on any machine. Ask for a version conda-forge has, commit a pixi.toml and pixi.lock that supply it, or add --lock none before -- to use the worker's own tools"
	if cause != nil {
		lines := strings.Split(cause.Error(), "\n")
		text += ". " + strings.Join(lines[:min(4, len(lines))], "\n")
	}
	return refusal(64, text)
}

// solve locks one set of packages, and says what came out of it.
func (s *suite) solve(ctx context.Context, want map[string]string, platforms []string, requests map[string]*request) error {
	type workspace struct {
		Name      string   `toml:"name"`
		Channels  []string `toml:"channels"`
		Platforms []string `toml:"platforms"`
	}
	manifest, err := toml.Marshal(struct {
		Workspace    workspace         `toml:"workspace"`
		Dependencies map[string]string `toml:"dependencies"`
	}{workspace{"tools", []string{"conda-forge"}, platforms}, want})
	if s.base != nil {
		manifest, err = withPackages(s.base["pixi.toml"], want)
	}
	if err != nil {
		return err
	}
	lock, err := lockTools(ctx, manifest, s.base["pixi.lock"])
	if err != nil {
		return err
	}
	s.supplied = nil
	for _, pkg := range slices.Sorted(maps.Keys(want)) {
		name := pkg + " " + strings.TrimSuffix(want[pkg], ".*")
		if m := regexp.MustCompile(`/` + regexp.QuoteMeta(pkg) + `-(\d[^-/]*)-[^/]*\.(conda|tar\.bz2)`).FindSubmatch(lock); m != nil {
			name = pkg + " " + string(m[1])
		}
		name = strings.Replace(name, "go-cgo", "go", 1)
		if r := requests[pkg]; r != nil {
			name += " (" + r.file + ")"
		}
		s.supplied = append(s.supplied, name)
	}
	s.generated = map[string][]byte{"pixi.toml": manifest, "pixi.lock": lock}
	if s.lock == "" {
		s.environment = contract.Environment{Backend: "pixi", LockFile: "pixi.lock", Files: s.generated}
	}
	if s.targets = nil; len(platforms) < 3 {
		s.targets = lockTargets(manifest)
	}
	return nil
}

// withPackages adds packages to the project's own Pixi manifest.
func withPackages(manifest []byte, want map[string]string) ([]byte, error) {
	var m map[string]any
	if err := toml.Unmarshal(manifest, &m); err != nil {
		return nil, err
	}
	deps, _ := m["dependencies"].(map[string]any)
	if deps == nil {
		deps = map[string]any{}
	}
	for pkg, version := range want {
		deps[pkg] = version
	}
	m["dependencies"] = deps
	return toml.Marshal(m)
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

var errNoPixi = errors.New("pixi isn't installed here")

// lockTools solves a manifest once and keeps the answer, so later runs use
// the same tools and the workers' prepared copy of them. Pixi keeps what the
// base lock, if any, already chose.
func lockTools(ctx context.Context, manifest, base []byte) ([]byte, error) {
	cache, err := os.UserCacheDir()
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(cache, "myce", "tools")
	kept := filepath.Join(dir, fmt.Sprintf("%x.lock", sha256.Sum256(append(slices.Clone(manifest), base...))))
	if lock, err := os.ReadFile(kept); err == nil {
		return lock, nil
	}
	if _, err := exec.LookPath("pixi"); err != nil {
		return nil, errNoPixi
	}
	work, err := os.MkdirTemp("", "myce-tools-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	if err := os.WriteFile(filepath.Join(work, "pixi.toml"), manifest, 0600); err != nil {
		return nil, err
	}
	if base != nil {
		if err := os.WriteFile(filepath.Join(work, "pixi.lock"), base, 0600); err != nil {
			return nil, err
		}
	}
	cmd := exec.CommandContext(ctx, "pixi", "lock", "--manifest-path", filepath.Join(work, "pixi.toml"))
	cmd.Dir = work
	if out, err := cmd.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("pixi lock: %s", strings.TrimSpace(string(out)))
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

var pixiPlatforms = map[string]contract.ExecutionTarget{"linux-64": {OS: "linux", Arch: "amd64"}, "linux-aarch64": {OS: "linux", Arch: "arm64"},
	"osx-arm64": {OS: "darwin", Arch: "arm64"}, "osx-64": {OS: "darwin", Arch: "amd64"}}

var generatedToolPlatforms = []string{"linux-64", "linux-aarch64", "osx-arm64"}

func generatedToolsCover(targets []contract.ExecutionTarget) bool {
	for _, t := range targets {
		if !slices.ContainsFunc(generatedToolPlatforms, func(platform string) bool {
			p := pixiPlatforms[platform]
			return (t.OS == "" || t.OS == p.OS) && (t.Arch == "" || t.Arch == p.Arch)
		}) {
			return false
		}
	}
	return true
}

// lockTargets are the machine kinds a Pixi manifest was solved for.
func lockTargets(manifest []byte) []contract.ExecutionTarget {
	var m struct {
		Workspace, Project struct{ Platforms []string }
	}
	if toml.Unmarshal(manifest, &m) != nil {
		return nil
	}
	var out []contract.ExecutionTarget
	for _, p := range append(m.Workspace.Platforms, m.Project.Platforms...) {
		if t, ok := pixiPlatforms[p]; ok {
			out = append(out, t)
		}
	}
	return out
}

// suite is how a command gets its tools: the project's own lock, or one
// generated from the tools the command names.
type suite struct {
	command     []string
	lock        string
	environment contract.Environment
	targets     []contract.ExecutionTarget
	supplied    []string // generated tools, nil when the project declares its own
	generated   map[string][]byte
	base        map[string][]byte // the project's own Pixi files that tools are added to
	note        string            // why the tools it names weren't supplied
	git         bool
}

// supplies reports a tool that Mycelium put in the generated lock.
func (s *suite) supplies(tool string) bool {
	pkg := strings.TrimSuffix(packages[tool], "-cgo") + " "
	return pkg != " " && slices.ContainsFunc(s.supplied, func(name string) bool { return strings.HasPrefix(name, pkg) })
}

func lockedTool(e contract.Environment, tool string, on []contract.ExecutionTarget) bool {
	if pkg := packages[tool]; pkg != "" && pixiInstalls(e.Files["pixi.lock"], pkg, on) {
		return true
	}
	switch path.Base(e.LockFile) {
	case "pixi.lock", "uv.lock":
		// provided also accepts tools whose presence these locks don't prove.
		return false
	default:
		return provided(e, tool, on)
	}
}

func suiteEnvironment(ctx context.Context, root, tree string, command []string, inputs map[string]string, chosen, lock, system string, declared ...string) (suite, error) {
	s := suite{command: command, lock: lock}
	out, err := git(ctx, root, "ls-tree", "-r", "-z", "--name-only", tree).Output()
	if err != nil {
		return s, err
	}
	files := strings.Split(string(out), "\x00")
	tools, said, err := namedTools(root, files, command, inputs)
	if err != nil {
		return s, err
	}
	s.git = asksGit(ctx, root, tree)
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
	dirs := workDirs(files, strings.Join(command, " "), said)
	if path.Base(s.lock) == "package-lock.json" && !slices.Contains(files, path.Join(path.Dir(s.lock), "pixi.lock")) && !slices.Contains(files, path.Join(path.Dir(s.lock), "pixi.toml")) {
		// The lock holds the packages but not the Node that runs them.
		err := s.generate(ctx, root, map[string]bool{"node": true}, dirs)
		var refused *Refusal
		if errors.As(err, &refused) {
			return s, err
		}
		if err != nil {
			s.note = "Node can't be supplied, so the job uses the worker's own. " + err.Error()
		}
		return s, nil
	}
	if chosen == "none" {
		// An explicit lockless run uses worker tools by default. A
		// declared tool can still be provided by a generated lock.
		s.lock = ""
		if targets, _ := narrowTargets(nil, system); !generatedToolsCover(targets) {
			declared = nil
		}
		if err := s.generateWithDeclared(ctx, root, map[string]bool{}, dirs, declared); err != nil {
			s.note = "The job uses the worker's own tools. " + err.Error()
		}
		if s.environment.LockFile == "" {
			s.lock = "none"
		}
		return s, nil
	}
	if s.lock == "" {
		if s.lock = toolLock(files, command); s.lock == "" {
			// The worker may have the tools, or the command may do without.
			if err := s.generateWithDeclared(ctx, root, tools, dirs, declared); err != nil {
				var refused *Refusal
				if errors.As(err, &refused) {
					return s, err
				}
				s.note = fmt.Sprintf("%s can't be supplied, so the job uses the worker's own if it has them. To choose them yourself, commit a pixi.toml and pixi.lock. %s", strings.Join(slices.Sorted(maps.Keys(tools)), ", "), err)
			}
			return s, nil
		}
		s.environment = contract.Environment{Backend: "pixi", LockFile: s.lock}
		if path.Dir(s.lock) != "." {
			s.lock = "" // init only detects a lock in the root
		}
	}
	if file := s.environment.LockFile; file != "" || path.Base(s.lock) == "pixi.lock" {
		lockFile := cmp.Or(file, s.lock)
		manifestFile := path.Join(path.Dir(lockFile), "pixi.toml")
		manifest, err := os.ReadFile(filepath.Join(root, manifestFile))
		if errors.Is(err, os.ErrNotExist) {
			return s, fmt.Errorf("nothing sent: restore %s beside %s from the same Pixi project, then rerun", manifestFile, lockFile)
		}
		if err != nil {
			return s, err
		}
		s.targets = lockTargets(manifest)
		if on, err := narrowTargets(s.targets, system); err == nil { // else the caller refuses it
			s.addLaunchers(ctx, root, contract.Environment{Backend: "pixi", LockFile: lockFile}, tools, dirs, on)
		}
	}
	return s, nil
}

// Keep the original command and its targets if the combined solve fails.
func (s *suite) generateWithDeclared(ctx context.Context, root string, tools map[string]bool, dirs, declared []string) error {
	if slices.ContainsFunc(declared, func(tool string) bool { return packages[tool] != "" }) {
		withDeclared := maps.Clone(tools)
		for _, tool := range declared {
			if packages[tool] != "" {
				withDeclared[tool] = true
			}
		}
		augmented := *s
		if err := augmented.generate(ctx, root, withDeclared, dirs, declared...); err == nil && augmented.targets == nil && augmented.note == "" {
			*s = augmented
			return nil
		}
	}
	return s.generate(ctx, root, tools, dirs)
}

// addLaunchers adds the launchers the command names to the project's Pixi lock
// if that doesn't install them on the kinds of machine the job can use. Workers
// don't carry them either.
func (s *suite) addLaunchers(ctx context.Context, root string, locked contract.Environment, tools map[string]bool, dirs []string, on []contract.ExecutionTarget) {
	if attachLock(&locked, root) != nil {
		return // refused with its remedy when the lock is read
	}
	missing := map[string]bool{}
	for _, tool := range launched {
		if tools[tool] && !provided(locked, tool, on) {
			missing[tool] = true
		}
	}
	added := suite{base: locked.Files}
	if err := added.generate(ctx, root, missing, dirs); err != nil {
		s.note = fmt.Sprintf("%s can't be added to %s, so the job uses the worker's own if it has it. %s", strings.Join(slices.Sorted(maps.Keys(missing)), ", "), locked.LockFile, err)
		return
	}
	if s.note = added.note; added.generated != nil {
		s.environment, s.supplied, s.generated, s.lock = added.environment, added.supplied, added.generated, ""
	}
}

// CheckoutProject reports the project submission would use in this checkout.
func CheckoutProject(ctx context.Context) string {
	root := checkoutRoot(ctx)
	if root == "" {
		return ""
	}
	name, _ := projectName(root)
	return name
}

// KnownCheckoutProject uses submission's lookup and requires project evidence
// before a command can change a job. The submission default supplies no evidence.
func KnownCheckoutProject(ctx context.Context) string {
	root := checkoutRoot(ctx)
	loose := root == ""
	if loose {
		root, _ = os.Getwd()
		if root == "" || adapterAncestor(root) == "" {
			return ""
		}
	}
	name, _, _ := knownProject(root, loose)
	return name
}

// adapterProject keeps a plain command under the name the project's saved
// entries use, so its history, share and policy stay together.
func adapterProject(root string) string {
	a, _ := checkoutAdapter(root)
	return a.Project
}

type projectSettings struct {
	Project     string `yaml:"project"`
	TrackedOnly bool   `yaml:"tracked_only"`
}

// Either checkout can restrict uploads from a linked worktree.
func checkoutAdapter(root string) (projectSettings, error) {
	local, err := readProjectSettings(root)
	if err != nil {
		return projectSettings{}, err
	}
	if main := mainCheckout(root); main != root {
		inherited, err := readProjectSettings(main)
		if err != nil {
			return projectSettings{}, err
		}
		if local == nil {
			local = inherited
		} else if inherited != nil {
			local.TrackedOnly = local.TrackedOnly || inherited.TrackedOnly
		}
	}
	if local == nil {
		return projectSettings{}, nil
	}
	return *local, nil
}

// Portable runs only need the checkout's project and upload policy.
func readProjectSettings(root string) (*projectSettings, error) {
	file := filepath.Join(root, ".mycelium", "adapter.yaml")
	if _, err := os.Lstat(file); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	data, err := readDocument(file)
	if err != nil {
		return nil, refusal(64, "adapter_invalid: cannot read .mycelium/adapter.yaml")
	}
	var a projectSettings
	if err := yaml.Unmarshal(data, &a); err != nil {
		return nil, refusal(64, "adapter_invalid: cannot parse .mycelium/adapter.yaml: "+err.Error())
	}
	return &a, nil
}

// launched are tools that fetch a project's own packages. Workers don't carry
// them, so a command that names one gets it even without a lock.
var launched = []string{"uv", "uvx", "node", "npm", "npx"}

// onlyLaunched keeps those of tools, and the Python they were asked for.
func onlyLaunched(tools map[string]bool) map[string]bool {
	out := map[string]bool{}
	for _, tool := range launched {
		if tools[tool] {
			out[tool] = true
		}
	}
	if len(out) > 0 {
		for tool := range tools {
			if python3Minor.MatchString(tool) || strings.HasPrefix(tool, "python3.") {
				out[tool] = true
			}
		}
	}
	return out
}

// supplyTools gives a saved entry without an environment its launchers and
// any declared tools that can be locked without restricting placement.
func supplyTools(ctx context.Context, s *contract.Spec, root string, o contract.Overrides) error {
	if s.Environment.LockFile != "" || s.Environment.Name != "" || s.Extension != "" || len(s.Run.Command) == 0 {
		return nil
	}
	dir := s.Run.Workdir
	tools, _, err := namedTools(filepath.Join(root, dir), s.Run.Command, s.Run.Command, nil)
	if err != nil {
		return err
	}
	production := s.EffectiveClass() == "production" || o.Class != nil && *o.Class == "production"
	declared := s.Needs.Tools
	for _, tool := range declared {
		tools[tool] = true
	}
	targets, _ := narrowTargets(s.Targets, o.OS)
	if production || !generatedToolsCover(targets) {
		declared = nil
	}
	var made suite
	if err := made.generateWithDeclared(ctx, root, onlyLaunched(tools), workDirs([]string{path.Join(dir, "file")}, dir), declared); err != nil || made.targets != nil {
		return nil // the worker may still have it
	}
	if made.environment.LockFile != "" {
		s.Environment = made.environment
		s.Needs.Tools = slices.DeleteFunc(slices.Clone(s.Needs.Tools), func(tool string) bool {
			if production {
				return slices.Contains(launched, tool)
			}
			return made.supplies(tool)
		})
	}
	return nil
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
	script, _ := gitCheckoutParts(inputs)
	return append([]string{"sh", "-c", script, "myce-git"}, command...)
}

const gitPathspecName = ".myce-inputs"
const gitInlinePathspec = "-- . ':(exclude).myce-*'%s"

func gitCheckoutParts(inputs []string) (script, pathspec string) {
	var untracked strings.Builder
	for _, name := range inputs {
		untracked.WriteString(" ':(exclude,literal)" + strings.ReplaceAll(name, "'", `'\''`) + "'")
	}
	script = fmt.Sprintf(gitCheckoutScript, untracked.String())
	// Linux limits a single exec argument to 32 pages, including its NUL.
	// Keep the existing command and submission identity below that limit.
	if len(script) < 128<<10 {
		return script, ""
	}
	untracked.Reset()
	untracked.WriteString(".\x00:(exclude).myce-*\x00")
	for _, name := range inputs {
		untracked.WriteString(":(exclude,literal)" + name + "\x00")
	}
	const fromFile = "--pathspec-from-file=" + gitPathspecName + " --pathspec-file-nul"
	script = strings.Replace(gitCheckoutScript, gitInlinePathspec, fromFile, 1)
	return script, untracked.String()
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
"$myce_git" init -q . && "$myce_git" add -A -f ` + gitInlinePathspec + ` && "$myce_git" commit -q --allow-empty -m 'Submitted working tree' && exec "$@"`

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

var errTargetSystem = errors.New("the project's tools aren't locked for")

// narrowTargets keeps the machine kinds that match a requested system.
func narrowTargets(targets []contract.ExecutionTarget, system string) ([]contract.ExecutionTarget, error) {
	if system == "" {
		return targets, nil
	}
	name, arch, _ := strings.Cut(system, "/")
	goos := map[string]string{"macos": "darwin", "darwin": "darwin", "mac": "darwin", "osx": "darwin", "linux": "linux"}[strings.ToLower(name)]
	if goos == "" || arch != "" && arch != "arm64" && arch != "amd64" {
		return nil, errors.New("--os must be macos or linux, optionally with /arm64 or /amd64")
	}
	if len(targets) == 0 {
		return []contract.ExecutionTarget{{OS: goos, Arch: arch}}, nil
	}
	var out []contract.ExecutionTarget
	for _, t := range targets {
		if t.OS == goos && (arch == "" || t.Arch == arch) {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w %s", errTargetSystem, system)
	}
	return out, nil
}

// Go keys compiled packages by their source directory unless paths are
// trimmed. Keep test results out of that cache. Explicit flags take
// precedence over GOFLAGS, including -trimpath=false and -count=N.
func (e *entry) defaultGoFlags(ctx context.Context, root, tree string, inputs map[string]string) {
	if _, set := e.Run.Env["GOFLAGS"]; set || e.Class == "production" || e.WorkerData == "ephemeral" {
		return
	}
	flags := "-count=1"
	if canTrimGoPaths(ctx, root, tree, inputs) {
		flags = "-trimpath " + flags
	}
	if e.Run.Env == nil {
		e.Run.Env = make(map[string]string)
	}
	e.Run.Env["GOFLAGS"] = flags
}

// A test may locate fixtures relative to a caller's file. Check the same
// Git tree we send, including edits. Keep paths if the search fails.
func canTrimGoPaths(ctx context.Context, root, tree string, inputs map[string]string) bool {
	// Apple Git uses POSIX ERE. Ignore prose such as "// Caller holds the lock".
	const callers = `(^|[^[:alnum:]_])[C]aller(s|sFrames)?([^[:alnum:]_]|$)`
	err := git(ctx, root, "grep", "-q", "-E", "-e", callers, "--and", "--not", "-e", `^[[:space:]]*//`, tree, "--", "*.go").Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		return false
	}
	for name, file := range inputs {
		if !strings.HasSuffix(name, ".go") {
			continue
		}
		path := under(root, file)
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() || info.Size() > maxDocument {
			return false
		}
		data, err := os.ReadFile(path)
		if err != nil || regexp.MustCompile(callers).Match(data) {
			return false
		}
	}
	return true
}
