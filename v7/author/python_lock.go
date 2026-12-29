package author

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path"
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

var requirementInclude = regexp.MustCompile(`^(?:-[rc]|--(?:requirement|constraint)(?:[= \t]|$))`)
var requirementContinuation = regexp.MustCompile(`\\\r?\n`)
var requirementHash = regexp.MustCompile(`(?m)(?:^|[ \t])--(?:require-hashes|hash)(?:[= \t\r\n]|$)`)
var portablePython = regexp.MustCompile(`^3\.(?:[89]|1[0-4])$`)

func checkRequirements(name string, data []byte) error {
	for _, line := range strings.Split(requirementContinuation.ReplaceAllString(string(data), ""), "\n") {
		if requirementInclude.MatchString(strings.TrimSpace(line)) {
			return fmt.Errorf("%s includes another requirements or constraints file. Create a self-contained lock with uv pip compile %q -o requirements.lock, then run with --lock requirements.lock", name, name)
		}
	}
	return nil
}

func unresolvedRequirements(e environment) (string, []byte) {
	name := path.Base(e.LockFile)
	if e.Backend != "" && e.Backend != "uv" || name != "requirements.txt" && !requirementsAlias(name) {
		return "", nil
	}
	raw := e.Files[name]
	if len(raw) == 0 || requirementHash.Match(raw) {
		return "", nil
	}
	for line := range bytes.Lines(raw) {
		line = bytes.TrimSpace(line)
		if len(line) != 0 && line[0] != '#' {
			return name, raw
		}
	}
	return "", nil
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

func compileRequirements(ctx context.Context, stage, python string, raw []byte) []byte {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	uv, err := env.AuthoringUV(ctx)
	if err != nil {
		return nil
	}
	// The sender resolves metadata only. Workers can still build sources.
	cmd := exec.CommandContext(ctx, uv, "--no-config", "pip", "compile", "--universal", "--python-version", python,
		"--no-header", "--no-annotate", "--emit-index-url", "--no-build", "--no-python-downloads", "-")
	cmd.Dir, cmd.Stdin, cmd.Env = stage, bytes.NewReader(raw), pythonResolverEnv()
	// Resolver diagnostics can quote credentials from local index or Git settings.
	out, err := cmd.Output()
	if err != nil || len(out) > maxDocument || checkCredentialArgs([]string{string(out)}) != nil {
		return nil
	}
	recipe := contract.EnvironmentRecipe{LockFile: "requirements.txt", Python: python, Files: map[string][]byte{"requirements.txt": out}}
	if len(out) == 0 {
		return []byte("# No packages for the selected Python version.\n")
	}
	if len(env.LockFindings(recipe)) != 0 {
		return nil
	}
	// Keep already complete lists of plain pins on their existing cache keys.
	defaultIndex := bytes.TrimPrefix(out, []byte("--index-url https://pypi.org/simple\n"))
	if len(bytes.TrimSpace(requirementPin.ReplaceAll(raw, nil))) == 0 &&
		len(bytes.TrimSpace(requirementPin.ReplaceAll(defaultIndex, nil))) == 0 {
		original, resolved := requirementPin.FindAllString(string(raw), -1), requirementPin.FindAllString(string(defaultIndex), -1)
		slices.Sort(original)
		slices.Sort(resolved)
		if slices.Equal(original, resolved) {
			return raw
		}
	}
	return out
}

func pythonResolverEnv() []string {
	return slices.DeleteFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, "MYCE_") })
}
