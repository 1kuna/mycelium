package author

import (
	"bytes"
	"context"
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
var pythonIndexSetting = regexp.MustCompile(`(?i)^(UV|PIP)_(?:(?:DEFAULT_|EXTRA_)?INDEX(?:_.*)?|NO_INDEX|FIND_LINKS|CONFIG_FILE)$`)
var uvProjectConfig = regexp.MustCompile(`(?m)^\s*\[\s*tool\s*\.\s*uv(?:[.\s\]])`)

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

func plainRequirements(raw []byte) bool {
	for line := range bytes.Lines(raw) {
		before, _, _ := bytes.Cut(line, []byte("#"))
		line = bytes.TrimSpace(before)
		if bytes.HasPrefix(line, []byte("-")) || bytes.Contains(line, []byte("--")) ||
			bytes.ContainsAny(line, "@/\\:$") {
			return false
		}
	}
	return true
}

func configuredPythonIndex(root, lock string) bool {
	for _, kv := range os.Environ() {
		key, value, _ := strings.Cut(kv, "=")
		if value != "" && pythonIndexSetting.MatchString(key) {
			return true
		}
	}
	home, _ := os.UserHomeDir()
	config, _ := os.UserConfigDir()
	dirs := []string{filepath.Join(root, filepath.Dir(lock)), root, "/etc"}
	for _, base := range []string{os.Getenv("XDG_CONFIG_HOME"), config, filepath.Join(home, ".config")} {
		if base != "" {
			dirs = append(dirs, filepath.Join(base, "uv"), filepath.Join(base, "pip"))
		}
	}
	for _, dir := range dirs {
		for _, name := range []string{"uv.toml", "pip.conf"} {
			if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
				return true
			}
		}
	}
	for _, dir := range dirs[:2] {
		if f, err := openRegular(filepath.Join(dir, "pyproject.toml")); err == nil {
			data, err := io.ReadAll(io.LimitReader(f, maxDocument+1))
			f.Close()
			if err != nil || len(data) > maxDocument || uvProjectConfig.Match(data) {
				return true
			}
		}
	}
	return false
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
		"--default-index", "https://pypi.org/simple", "--no-header", "--no-annotate", "--no-build", "--no-python-downloads", "--no-cache", "-")
	cmd.Dir, cmd.Stdin = stage, bytes.NewReader(raw)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + stage}
	if offline := os.Getenv("UV_OFFLINE"); offline != "" {
		cmd.Env = append(cmd.Env, "UV_OFFLINE="+offline)
	}
	// Resolver diagnostics can quote credentials from local index or Git settings.
	out, err := cmd.Output()
	if err != nil || len(out) > maxDocument || !plainRequirements(out) || checkCredentialArgs([]string{string(out)}) != nil {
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
	if len(bytes.TrimSpace(requirementPin.ReplaceAll(raw, nil))) == 0 &&
		len(bytes.TrimSpace(requirementPin.ReplaceAll(out, nil))) == 0 {
		original, resolved := requirementPin.FindAllString(string(raw), -1), requirementPin.FindAllString(string(out), -1)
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

func sameRequirementsSource(a, b contract.Spec) bool {
	return len(b.Environment.Files["requirements.txt"]) != 0 && a.Environment.LockFile == b.Environment.LockFile &&
		a.Environment.Python == b.Environment.Python && maps.Equal(a.Files, b.Files)
}

func (pl *plan) resolveRequirements(ctx context.Context, stage string, s *spec) {
	name, raw := unresolvedRequirements(s.Environment)
	if pl.discovery == nil || raw == nil || !plainRequirements(raw) {
		return
	}
	if pl.receipts != "" {
		// The final key includes the multipart source layout.
		dir := filepath.Join(pl.receipts, digest([]string{pl.Project, s.SubmissionKey}))
		if saved, _, err := pl.existingStage(dir, s.SubmissionKey); err == nil && sameRequirementsSource(s.contract(), saved.Spec) {
			s.Environment.Files = map[string][]byte{name: saved.Spec.Environment.Files["requirements.txt"]}
			return
		}
	}
	if configuredPythonIndex(pl.root, s.Environment.LockFile) {
		return
	}
	if pins := compileRequirements(ctx, stage, s.Environment.Python, raw); pins != nil {
		s.Environment.Files = map[string][]byte{name: pins}
	} else {
		pl.discovery.Notes = append(pl.discovery.Notes, "Could not resolve "+s.Environment.LockFile+" on this computer. Sending the original requirements.")
	}
}
