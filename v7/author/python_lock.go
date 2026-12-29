package author

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

var namedRequirements = regexp.MustCompile(`^requirements(?:[-_.][a-z0-9._-]+)?\.(?:txt|lock)$`)

func requirementsAlias(name string) bool {
	base := strings.ToLower(path.Base(name))
	return path.Base(name) != "requirements.txt" && namedRequirements.MatchString(base)
}

func isRequirements(name string) bool {
	return filepath.Base(name) == "requirements.txt" || requirementsAlias(name)
}

var requirementWhitespace = strings.NewReplacer("\r\n", "\n", "\r", "\n")
var requirementsComment = regexp.MustCompile(`(?m)(?:^|[ \t]+)#.*$|\\\n`)
var requirementHash = regexp.MustCompile(`(?:^|[ \t])--(?:require-hashes(?:[ \t]|$)|hash(?:[= \t]|$))`)
var requirementURLQuery = regexp.MustCompile(`://[^\s#]+\?`)
var portablePython = regexp.MustCompile(`^3\.(?:[89]|1[0-4])$`)

type requirementsInput struct {
	files               map[string][]byte
	hashed, constraints bool
	lines               []string
}

func (r *requirementsInput) resolve() bool { return len(r.lines) != 0 && !r.hashed }
func (r *requirementsInput) rewrite() bool { return r.resolve() || len(r.files) > 1 }

func checkRequirementCredentials(data []byte) error {
	token := os.Getenv("MYCE_TOKEN")
	if credentialArg.Match(data) || requirementURLQuery.Match(data) || token != "" && strings.Contains(string(data), token) {
		return errors.New("remove embedded credentials and URL queries from Python requirements, use separate index authentication")
	}
	return nil
}

func readRequirements(root, name string) (*requirementsInput, error) {
	project, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	defer project.Close()

	r := &requirementsInput{files: make(map[string][]byte)}
	active := make(map[string]bool)
	total, reads := 0, 0
	var read func(string, bool) error
	read = func(file string, constraint bool) error {
		reads++
		if reads > 256 {
			return errors.New("too many Python requirements includes")
		}
		if active[file] {
			return errors.New("Python requirements include each other in a loop")
		}
		data, seen := r.files[file]
		if !seen {
			info, err := project.Lstat(file)
			if err != nil || !info.Mode().IsRegular() {
				return errors.New("Python requirements and includes must be regular files inside the checkout")
			}
			if info.Size() > int64(maxDocument-total) {
				return errors.New("Python requirements and includes exceed 1 MiB")
			}
			data, err = readLockFile(project, file)
			if err != nil {
				return errors.New("cannot read Python requirements in the checkout")
			}
			if err := checkRequirementCredentials(data); err != nil {
				return err
			}
			total += len(data)
			r.files[file] = data
		}
		active[file] = true
		defer delete(active, file)
		logical := requirementsComment.ReplaceAllString(requirementWhitespace.Replace(strings.TrimPrefix(string(data), "\uFEFF")), " ")
		for raw := range strings.SplitSeq(logical, "\n") {
			line := strings.TrimSpace(raw)
			if line == "" {
				continue
			}
			if flag := requirementInclude.FindString(line); flag != "" {
				relative := strings.TrimSpace(line[len(flag):])
				if len(relative) > 1 && (relative[0] == '\'' || relative[0] == '"') && relative[len(relative)-1] == relative[0] {
					relative = relative[1 : len(relative)-1]
				}
				if filepath.IsAbs(relative) || strings.ContainsAny(relative, ":\\$") {
					return errors.New("Python requirements include must name a file inside the checkout")
				}
				child := path.Join(path.Dir(file), relative)
				if relative == "" || !filepath.IsLocal(child) {
					return errors.New("Python requirements include must name a file inside the checkout")
				}
				isConstraint := constraint || strings.HasPrefix(flag, "-c") || strings.HasPrefix(flag, "--constraint")
				r.constraints = r.constraints || isConstraint
				if err := read(child, isConstraint); err != nil {
					return err
				}
				continue
			}
			r.hashed = r.hashed || requirementHash.MatchString(line)
			if !constraint {
				r.lines = append(r.lines, line)
			}
		}
		return nil
	}
	if err := read(name, false); err != nil {
		return nil, err
	}
	return r, nil
}

func senderPython(ctx context.Context, tool string) string {
	if tool != "python" && tool != "python3" {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, tool, "-I", "-S", "-c",
		"import sys; print('%d.%d' % sys.version_info[:2] if sys.implementation.name == 'cpython' else '')")
	cmd.Env = pythonResolverEnv()
	out, err := cmd.Output()
	if version := strings.TrimSpace(string(out)); err == nil && portablePython.MatchString(version) {
		return version
	}
	return ""
}

func (r *requirementsInput) freeze(ctx context.Context, stage string, e *environment) error {
	if !r.rewrite() {
		return nil
	}
	pins := []byte(strings.Join(r.lines, "\n") + "\n")
	if r.hashed {
		if r.constraints {
			return errors.New("combine hashed Python requirements and constraints into one lock before submitting")
		}
	} else {
		var err error
		pins, err = r.compile(ctx, stage, e.LockFile, e.Python)
		if err != nil {
			return err
		}
	}
	e.Files = map[string][]byte{filepath.Base(e.LockFile): pins}
	return nil
}

func (r *requirementsInput) compile(ctx context.Context, stage, lock, python string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	uv, err := env.AuthoringUV(ctx)
	if err != nil {
		return nil, errors.New("could not get uv to resolve Python requirements. Install uv or reconnect and retry")
	}
	work, err := os.MkdirTemp(stage, "requirements-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	for name, data := range r.files {
		file := filepath.Join(work, name)
		if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(file, data, 0600); err != nil {
			return nil, err
		}
	}
	pins, err := os.CreateTemp(stage, "requirements-lock-")
	if err != nil {
		return nil, err
	}
	defer os.Remove(pins.Name())
	cmd := exec.CommandContext(ctx, uv, "--no-config", "pip", "compile", "--universal", "--python-version", python,
		"--no-header", "--no-annotate", "--emit-index-url", "--emit-build-options", "--no-build", "--no-python-downloads", lock)
	cmd.Dir, cmd.Stdout, cmd.Env = work, pins, pythonResolverEnv()
	// Resolver errors can quote authenticated index URLs or Git settings.
	err = errors.Join(cmd.Run(), pins.Close())
	if err != nil {
		return nil, fmt.Errorf("could not resolve %s for Python %s. Check package versions, index access and the network, or supply a complete hashed lock", lock, python)
	}
	root, err := os.OpenRoot(stage)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	data, err := readLockFile(root, filepath.Base(pins.Name()))
	if err != nil {
		return nil, errors.New("could not read resolved Python requirements within the submission size limit")
	}
	if err := checkRequirementCredentials(data); err != nil {
		return nil, err
	}
	if len(data) == 0 {
		data = []byte("# No packages for the selected Python version.\n")
	}
	if err := contract.ValidationErrors(env.LockFindings(contract.EnvironmentRecipe{
		LockFile: "requirements.txt", Python: python, Files: map[string][]byte{"requirements.txt": data},
	})...); err != nil {
		return nil, err
	}
	return data, nil
}

func pythonResolverEnv() []string {
	return slices.DeleteFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, "MYCE_") })
}

var requirementInclude = regexp.MustCompile(`^(?:-[rc]|--(?:requirement|constraint)(?:[= \t]|$))`)
var requirementContinuation = regexp.MustCompile(`\\\r?\n`)

func checkRequirements(name string, data []byte) error {
	for _, line := range strings.Split(requirementContinuation.ReplaceAllString(string(data), ""), "\n") {
		if requirementInclude.MatchString(strings.TrimSpace(line)) {
			return fmt.Errorf("%s includes another requirements or constraints file. Use a self-contained requirements file or stage the included files and run the installer with --lock none", name)
		}
	}
	return nil
}
