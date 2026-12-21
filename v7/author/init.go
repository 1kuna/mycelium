package author

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// InitOptions is `myce init`.
type InitOptions struct {
	Entry, Lock, Python string
	Resumable           bool
	Outputs             []string
	Command             []string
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
	return errors.Join(err, f.Close())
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
		if command[0] == "" || strings.ContainsRune(arg, 0) || filepath.IsAbs(arg) {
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
	project := strings.Trim(regexp.MustCompile(`[^a-zA-Z0-9_-]+`).ReplaceAllString(filepath.Base(dir), "-"), "-")
	if project == "" {
		project = "project"
	}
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

// detectLock finds the project's default lock (or the one named), or nil.
func detectLock(root, lock, python string) (*environment, error) {
	has := func(name string) bool {
		info, err := os.Stat(filepath.Join(root, name))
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
	switch lock {
	case "package-lock.json":
		if !has(lock) || !has("package.json") {
			return nil, errors.New("init: npm needs package-lock.json and package.json in the project root")
		}
		return &environment{Backend: "npm", LockFile: lock}, nil
	case "pixi.lock":
		if !has("pixi.lock") || !has("pixi.toml") {
			return nil, errors.New("init: a Pixi environment needs pixi.lock and pixi.toml in the project root")
		}
		return &environment{Backend: "pixi", LockFile: "pixi.lock"}, nil
	case "uv.lock", "pylock.toml", "requirements.txt":
		if !has(lock) || lock == "uv.lock" && !has("pyproject.toml") {
			return nil, fmt.Errorf("init: restore %s and its project metadata", lock)
		}
		if python == "" {
			python = projectPython(root)
		}
		if python == "" {
			return nil, errors.New("init: cannot tell the Python version from .python-version or requires-python; pass --python 3.X")
		}
		return &environment{LockFile: lock, Python: python}, nil
	}
	return nil, errors.New("init: --lock must be pixi.lock, uv.lock, pylock.toml, requirements.txt or package-lock.json")
}

var pythonMinor = regexp.MustCompile(`(\d+\.\d+)`)

// projectPython reads .python-version, then requires-python's lower bound.
func projectPython(root string) string {
	if b, err := os.ReadFile(filepath.Join(root, ".python-version")); err == nil {
		if m := pythonMinor.FindString(strings.TrimSpace(strings.SplitN(string(b), "\n", 2)[0])); m != "" {
			return m
		}
	}
	b, err := os.ReadFile(filepath.Join(root, "pyproject.toml"))
	if err != nil {
		return ""
	}
	if m := regexp.MustCompile(`(?m)^\s*requires-python\s*=\s*["'][^"']*>=\s*(\d+\.\d+)`).FindSubmatch(b); m != nil {
		return string(m[1])
	}
	return ""
}
