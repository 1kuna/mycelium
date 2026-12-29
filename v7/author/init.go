package author

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// InitOptions is `myce init`.
type InitOptions struct {
	Entry, Lock, Python string
	Resumable           bool
	Outputs             []string
	Command             []string
	Note                func(string)
}

// Init writes the smallest adapter into dir/.mycelium/adapter.yaml: one
// entry running the command in the environment the project's lock file
// describes, with no targets or needs, so it runs wherever it fits. An
// existing adapter is never overwritten.
func Init(dir string, o InitOptions) error {
	if o.Entry == "" {
		o.Entry = "test"
	}
	if !nameRule.MatchString(o.Entry) {
		return errors.New("init: entry names use lowercase letters, digits, '.', '_' and '-'")
	}
	if slices.ContainsFunc(o.Command, filepath.IsAbs) {
		return errors.New("init: command arguments must be portable; use project-relative paths")
	}
	e, project, err := discoverCommand(dir, o)
	if err != nil {
		return err
	}
	type initRun struct {
		Command []string `yaml:"command"`
	}
	type initEntry struct {
		Run         initRun           `yaml:"run,flow"`
		Environment *environment      `yaml:"environment,omitempty,flow"`
		Outputs     map[string]string `yaml:"outputs,omitempty"`
		Advanced    *advanced         `yaml:"advanced,omitempty,flow"`
	}
	value := initEntry{Run: initRun{e.Run.Command}, Outputs: e.Outputs, Advanced: e.Advanced}
	if e.Environment.LockFile != "" {
		value.Environment = &e.Environment
	}
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err = enc.Encode(struct {
		Project string               `yaml:"project"`
		Entries map[string]initEntry `yaml:"entries"`
	}{project, map[string]initEntry{o.Entry: value}}); err != nil {
		return err
	}
	a, err := decodeAdapter(buf.Bytes())
	if err == nil {
		_, err = a.selectEntry(o.Entry, "")
	}
	if err != nil {
		return fmt.Errorf("adapter_invalid: %w", err)
	}
	path := filepath.Join(dir, ".mycelium", "adapter.yaml")
	if err = os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return fmt.Errorf("init: cannot create .mycelium/adapter.yaml (an existing adapter is preserved): %w", err)
	}
	_, err = f.Write(buf.Bytes())
	if err = errors.Join(err, f.Close()); err == nil && e.Environment.pythonDefault && o.Note != nil {
		o.Note(defaultPythonNote)
	}
	return err
}

// discoverCommand is shared by the editable adapter and the in-memory run.
func discoverCommand(dir string, o InitOptions) (entry, string, error) {
	env, err := detectLock(dir, o.Lock, o.Python)
	if err != nil {
		return entry{}, "", err
	}
	command := o.Command
	if len(command) == 0 {
		switch {
		case o.Resumable:
			return entry{}, "", errors.New("init: pass a checkpoint-aware command: myce init --resumable -- COMMAND ARGS")
		case env == nil:
			return entry{}, "", errors.New("init: no pixi.lock or uv.lock found; pass the command to run with installed tools: myce init -- COMMAND ARGS")
		}
		command = []string{"python", "-m", "pytest"}
	}
	for _, arg := range command {
		if command[0] == "" || strings.ContainsRune(arg, 0) {
			return entry{}, "", errors.New("init: command arguments must be portable; use project-relative paths")
		}
	}
	var outputs map[string]string
	for _, name := range o.Outputs {
		if !outputDeclaration(name) {
			return entry{}, "", errors.New("init: --output must be a clean relative file, folder/ or glob")
		}
		if outputs == nil {
			outputs = map[string]string{}
		}
		outputs[name] = "results"
	}
	project := inferredProject(dir)
	var e entry
	e.Run.Command = command
	e.Outputs = outputs
	if o.Resumable {
		e.Advanced = &advanced{Resumable: true, CheckpointPolicy: "local_files"}
	}
	if env != nil {
		e.Environment = *env
	}
	return e, project, nil
}

const defaultPython = "3.12"
const defaultPythonNote = "Using Python 3.12 because the project does not specify a version. Set .python-version or requires-python in pyproject.toml to choose another."

// inferredProject names a project after the repository it was cloned from, or
// else its folder.
func inferredProject(dir string) string {
	home, name := repository(dir)
	return normalizeProject(cmp.Or(name, filepath.Base(mainCheckout(home))))
}

func normalizeProject(name string) string {
	return cmp.Or(strings.Trim(regexp.MustCompile(`[^a-zA-Z0-9_-]+`).ReplaceAllString(name, "-"), "-"), "project")
}

// detectLock finds the project's default lock (or the one named), or nil.
func detectLock(root, lock, python string) (*environment, error) {
	has := func(name string) bool {
		info, err := os.Stat(filepath.Join(root, filepath.FromSlash(name)))
		return err == nil && info.Mode().IsRegular()
	}
	if lock == "" {
		switch {
		case has("pixi.lock") && has("uv.lock"):
			return nil, errors.New("init: both pixi.lock and uv.lock exist; choose one with --lock")
		case has("pixi.lock"):
			lock = "pixi.lock"
		case has("uv.lock"):
			lock = "uv.lock"
		default:
			return nil, nil
		}
	}
	if lock == "none" {
		return nil, nil
	}
	if !inputName(lock) || filepath.ToSlash(filepath.Clean(lock)) != lock {
		return nil, errors.New("init: --lock needs a clean path inside the checkout")
	}
	base, dir := path.Base(lock), path.Dir(lock)
	near := func(name string) string { return path.Join(dir, name) }
	if requirementsAlias(base) {
		data, err := projectLockBytes(root, lock)
		if err != nil {
			return nil, fmt.Errorf("init: read %s: %w", lock, err)
		}
		if err := checkRequirements(lock, data); err != nil {
			return nil, err
		}
		base = "requirements.txt"
	}
	switch base {
	case "package-lock.json":
		if !has(lock) || !has(near("package.json")) {
			return nil, errors.New("init: npm needs package-lock.json and package.json beside the lock")
		}
		return &environment{Backend: "npm", LockFile: lock}, nil
	case "pixi.lock":
		if !has(lock) || !has(near("pixi.toml")) {
			return nil, errors.New("init: a Pixi environment needs pixi.lock and pixi.toml beside the lock")
		}
		return &environment{Backend: "pixi", LockFile: lock}, nil
	case "uv.lock", "pylock.toml", "requirements.txt":
		if !has(lock) || base == "uv.lock" && !has(near("pyproject.toml")) {
			return nil, fmt.Errorf("init: restore %s and its project metadata", lock)
		}
		var projectRule string
		if python == "" {
			var err error
			python, projectRule, err = projectPythonMetadata(filepath.Join(root, filepath.FromSlash(dir)))
			if err == nil && python == "" && projectRule == "" && dir != "." {
				python, projectRule, err = projectPythonMetadata(root)
			}
			if err != nil {
				return nil, err
			}
		}
		rule := projectRule
		if base == "uv.lock" {
			data, err := projectLockBytes(root, lock)
			if err != nil {
				return nil, err
			}
			if locked := pythonRequirement(data); locked != "" {
				rule = strings.Trim(projectRule+","+locked, ",")
			}
		}
		if rule != "" {
			if python == "" {
				python = pythonForRequirement(rule, projectRule != "")
			} else if v, parts := parseVersion(python); parts != 0 {
				requested := span{v, after(v, parts)}
				if !slices.ContainsFunc(pythonRequirements(rule), func(s span) bool {
					overlap := s.and(requested)
					return overlap.has(overlap.lo)
				}) {
					return nil, fmt.Errorf("init: Python %s does not satisfy requires-python %s", python, rule)
				}
			}
			if python == "" {
				return nil, fmt.Errorf("init: no Python version satisfies requires-python %s", rule)
			}
		}
		return &environment{LockFile: lock, Python: cmp.Or(python, defaultPython), pythonDefault: python == ""}, nil
	}
	return nil, errors.New("init: --lock must be pixi.lock, uv.lock, pylock.toml, a Python requirements file, package-lock.json or none")
}

var pythonMinor = regexp.MustCompile(`^v?(\d+\.\d+(?:\.\d+)?)`)

// projectPython reads .python-version, then requires-python's lower bound.
func projectPython(root string) (string, error) {
	python, rule, err := projectPythonMetadata(root)
	if err == nil && python == "" && rule != "" {
		python = pythonForRequirement(rule, true)
		if python == "" {
			return "", errors.New("init: no Python version satisfies requires-python in pyproject.toml")
		}
	}
	return python, err
}

func projectPythonMetadata(root string) (pin, rule string, err error) {
	read := func(name string) ([]byte, error) {
		f, err := openRegular(filepath.Join(root, name))
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("init: cannot read %s: %w", name, err)
		}
		defer f.Close()
		b, err := io.ReadAll(io.LimitReader(f, maxDocument+1))
		if err == nil && len(b) > maxDocument {
			err = errors.New("file exceeds 1 MiB")
		}
		if err != nil {
			return nil, fmt.Errorf("init: cannot read %s: %w", name, err)
		}
		return b, nil
	}
	b, err := read(".python-version")
	if err != nil {
		return "", "", err
	}
	if m := pythonMinor.FindStringSubmatch(strings.TrimSpace(strings.SplitN(string(b), "\n", 2)[0])); m != nil {
		pin = m[1]
	}
	b, err = read("pyproject.toml")
	return pin, pythonRequirement(b), err
}
