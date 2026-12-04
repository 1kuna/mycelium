package authoring

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
	"mycelium/internal/myce"
)

type ScaffoldOptions struct {
	Entry, Lock, Python string
	Resumable           bool
	Command             []string
	Outputs             map[string]string
}

type Scaffold struct {
	Path, Tools string
	Command     []string
}

// ScaffoldAdapter validates a project adapter and exclusively creates its source file.
func ScaffoldAdapter(root string, opts ScaffoldOptions) (Scaffold, error) {
	if !ValidName(opts.Entry) {
		return Scaffold{}, errors.New("init: entry names use lowercase letters, digits, '.', '_' and '-'")
	}
	environment, err := detectProjectLock(root, opts.Lock, opts.Python)
	if err != nil {
		return Scaffold{}, err
	}
	command := opts.Command
	if len(command) == 0 {
		if opts.Resumable {
			return Scaffold{}, errors.New("init: pass a checkpoint-aware command: myce init --resumable -- COMMAND ARGS")
		}
		if environment == nil {
			return Scaffold{}, errors.New("init: no project lock found; pass the command to run with installed tools: myce init -- COMMAND ARGS")
		}
		if environment.Backend == "npm" {
			command = []string{"npm", "test"}
		} else {
			command = []string{"python", "-m", "pytest"}
		}
	}
	for _, arg := range command {
		if command[0] == "" || strings.ContainsRune(arg, '\x00') || filepath.IsAbs(arg) {
			return Scaffold{}, errors.New("init: command arguments must be portable; use project-relative paths")
		}
	}
	project := strings.Trim(regexp.MustCompile(`[^a-zA-Z0-9_-]+`).ReplaceAllString(filepath.Base(root), "-"), "-")
	if project == "" {
		project = "project"
	}
	type initRun struct {
		Command []string `yaml:"command"`
	}
	type initEntry struct {
		Run         initRun           `yaml:"run,flow"`
		Environment *myce.Environment `yaml:"environment,omitempty,flow"`
		Outputs     map[string]string `yaml:"outputs,omitempty"`
		Advanced    *myce.Advanced    `yaml:"advanced,omitempty,flow"`
	}
	value := initEntry{Run: initRun{command}, Environment: environment, Outputs: opts.Outputs}
	if opts.Resumable {
		value.Advanced = &myce.Advanced{Resumable: true, CheckpointPolicy: "local_files"}
	}
	var buffer bytes.Buffer
	encoder := yaml.NewEncoder(&buffer)
	encoder.SetIndent(2)
	if err = encoder.Encode(struct {
		Project string               `yaml:"project"`
		Entries map[string]initEntry `yaml:"entries"`
	}{project, map[string]initEntry{opts.Entry: value}}); err != nil {
		return Scaffold{}, err
	}
	data := buffer.Bytes()
	a, err := DecodeAdapter(data)
	if err != nil {
		return Scaffold{}, fmt.Errorf("adapter_invalid: %w", err)
	}
	p, _, err := SelectEntry(a, opts.Entry)
	if err != nil {
		return Scaffold{}, fmt.Errorf("adapter_invalid: %w", err)
	}
	// DecodeAdapter already validates output declarations, so
	// transport validation waits until run attaches the source file manifest.
	validation := p.Spec
	validation.Outputs = nil
	if err = validation.Validate(); err != nil {
		return Scaffold{}, fmt.Errorf("adapter_invalid: %w", err)
	}
	path := filepath.Join(".mycelium", "adapter.yaml")
	if err = os.MkdirAll(filepath.Join(root, filepath.Dir(path)), 0755); err != nil {
		return Scaffold{}, err
	}
	file, err := os.OpenFile(filepath.Join(root, path), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return Scaffold{}, fmt.Errorf("init: cannot create %s (an existing adapter is preserved): %w", path, err)
	}
	if _, err = file.Write(data); err != nil {
		file.Close()
		return Scaffold{}, err
	}
	if err = file.Close(); err != nil {
		return Scaffold{}, err
	}
	using := "installed tools"
	if environment != nil {
		using = environment.LockFile
	}
	return Scaffold{Path: path, Tools: using, Command: command}, nil
}

// detectProjectLock selects the project's lock and verifies its manifest.
func detectProjectLock(root, lock, python string) (*myce.Environment, error) {
	has := func(name string) bool {
		info, err := os.Stat(filepath.Join(root, name))
		return err == nil && info.Mode().IsRegular()
	}
	backends := map[string]string{"pixi.lock": "pixi", "uv.lock": "uv", "package-lock.json": "npm"}
	if lock == "" {
		var candidates []string
		for _, name := range []string{"pixi.lock", "uv.lock", "package-lock.json"} {
			if has(name) {
				candidates = append(candidates, name)
			}
		}
		switch len(candidates) {
		case 0:
			return nil, nil
		case 1:
			lock = candidates[0]
		default:
			// npm can use Pixi solely to supply Node. Choose explicitly when
			// both are available so a mixed-language project's intent is clear.
			return nil, fmt.Errorf("init: multiple locks found (%s); choose one with --lock", strings.Join(candidates, ", "))
		}
	}
	backend, ok := backends[lock]
	if !ok {
		return nil, errors.New("init: --lock must be pixi.lock, uv.lock or package-lock.json")
	}
	_, inputs, err := myce.EnvironmentLockInputs(backend, lock)
	if err != nil {
		return nil, err
	}
	for _, name := range inputs {
		if !has(name) {
			return nil, fmt.Errorf("init: %s requires %s in the project root", lock, name)
		}
	}
	environment := &myce.Environment{Backend: backend, LockFile: lock}
	if backend == "uv" {
		if python == "" {
			python = projectPython(root)
		}
		if python == "" {
			return nil, errors.New("init: cannot tell the Python version from .python-version or requires-python; pass --python 3.X")
		}
		environment.Backend, environment.Python = "", python
	}
	return environment, nil
}

var pythonMinor = regexp.MustCompile(`(\d+\.\d+)`)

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
