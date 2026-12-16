package env

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pelletier/go-toml/v2"
	"golang.org/x/mod/semver"
	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
)

// uv kept lock schema 1 when it added table values for rolling per-package
// cutoffs. uv <= 0.9.16 expects a timestamp string at the same location.
const uvRollingCutoffVersion = "0.9.17"

// Format ceilings of the pinned releases. Other releases can decide for
// themselves in frozen mode.
const (
	pinnedUVLockFormat   = 1
	pinnedPixiLockFormat = 7
)

type installerLock struct {
	tool, filename string
	format         uint64
	rollingCutoffs bool
}

// Reject syntax errors independently of the worker's uv version. A
// syntactically valid lock may still require a newer worker tool.
func validateUVLock(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	var lock map[string]any
	err := toml.Unmarshal(data, &lock)
	if err == nil {
		return nil
	}
	var decode *toml.DecodeError
	location := ""
	if errors.As(err, &decode) {
		line, column := decode.Position()
		location = fmt.Sprintf(" at line %d, column %d", line, column)
	}
	return invalidRecipe(invalid("job_environment_invalid", "uv.lock has invalid TOML"+location+"; regenerate the lock"))
}

var uvLockParseRejection = regexp.MustCompile("(?m)^error: Failed to parse `uv\\.lock`[ \t]*\r?$" +
	"(?:\n[ \t]+Caused by: TOML parse error at line ([0-9]+), column ([0-9]+)[ \t]*\r?$)?")

func rejectedUVLock(output []byte, err error) error {
	rejection := uvLockParseRejection.FindSubmatch(output)
	if rejection == nil {
		return nil
	}
	reason := "uv rejected the contents of uv.lock"
	if rejection[1] != nil {
		line, lineErr := strconv.ParseUint(string(rejection[1]), 10, 32)
		column, columnErr := strconv.ParseUint(string(rejection[2]), 10, 32)
		if lineErr == nil && columnErr == nil {
			reason += fmt.Sprintf(" at line %d, column %d", line, column)
		}
	}
	return errors.Join(invalidRecipe(invalid("job_environment_invalid", reason+"; regenerate the lock")), err)
}

func readInstallerLock(recipe contract.EnvironmentRecipe, tool string) installerLock {
	switch tool {
	case "uv":
		data := recipe.Files["uv.lock"]
		if len(data) == 0 {
			break
		}
		l := installerLock{tool: tool, filename: "uv.lock"}
		var lock struct {
			Version uint64
			Options struct {
				ExcludeNewerPackage map[string]any `toml:"exclude-newer-package"`
			}
		}
		if toml.Unmarshal(data, &lock) != nil {
			return l // uv supplies the semantic error and source position
		}
		l.format = lock.Version
		for _, value := range lock.Options.ExcludeNewerPackage {
			if table, ok := value.(map[string]any); ok && table["timestamp"] != nil && table["span"] != nil {
				l.rollingCutoffs = true
				break
			}
		}
		return l
	case "pixi":
		if data := recipe.Files["pixi.lock"]; len(data) != 0 {
			var lock struct{ Version uint64 }
			if yaml.Unmarshal(data, &lock) == nil {
				return installerLock{tool: tool, filename: "pixi.lock", format: lock.Version}
			}
		}
	case "npm":
		if data := recipe.Files["package-lock.json"]; len(data) != 0 {
			var lock struct {
				Version uint64 `json:"lockfileVersion"`
			}
			if json.Unmarshal(data, &lock) == nil {
				return installerLock{tool: tool, filename: "package-lock.json", format: lock.Version}
			}
		}
	}
	return installerLock{}
}

func (l installerLock) rejectedBy(output string, version func() string) bool {
	switch l.tool {
	case "uv":
		return l.format > pinnedUVLockFormat && strings.Contains(output, "uses an unsupported schema version") ||
			l.rollingCutoffs && strings.Contains(output, "failed to parse `uv.lock`") &&
				strings.Contains(output, "invalid type: map, expected a timestamp string")
	case "pixi":
		return l.format > 0 && strings.Contains(output, "lock-file version") &&
			strings.Contains(output, "is newer than supported")
	case "npm":
		if l.format > 0 && strings.Contains(output, "unsupported lockfile version") {
			return true
		}
		missingTree := strings.Contains(output, "npm err! cannot read properties of undefined (reading '") ||
			strings.Contains(output, "npm err! cannot read property '") && strings.Contains(output, "' of undefined")
		return l.format == 3 && missingTree && (version == nil || semver.Compare("v"+version(), "v7.0.0") < 0)
	}
	return false
}

func (l installerLock) failure(version string, err error) *contract.CauseError {
	failure := buildFailure(contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticLockVersion, err)
	worker := "the worker's " + l.tool
	if version != "" {
		worker += " " + version
	}
	switch {
	case l.rollingCutoffs && l.format == pinnedUVLockFormat:
		failure.Cause.Reason = fmt.Sprintf("uv.lock uses rolling per-package cutoffs that require uv %s or newer and cannot be read by %s",
			uvRollingCutoffVersion, worker)
	case l.tool == "npm" && l.format == 3:
		failure.Cause.Reason = fmt.Sprintf("package-lock.json format 3 requires npm 7 or newer and cannot be read by %s", worker)
	default:
		failure.Cause.Reason = fmt.Sprintf("%s format %d is newer than %s can read", l.filename, l.format, worker)
	}
	return failure
}

var packageManagerVersion = regexp.MustCompile(`^[0-9]{1,4}\.[0-9]{1,4}\.[0-9]{1,4}(?:-(?:rc|beta|alpha)\.[0-9]{1,4})?$`)

// Read the selected executable's version through the same runtime as the
// installer. Only a numeric release from this probe can appear in a cause.
func (c *Cache) installerVersion(ctx context.Context, argv0, dir string, environ map[string]string, req contract.EnvRequest, tool string) (version string, upstream bool) {
	var output installerOutput
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err := c.exec(ctx, []string{argv0, "--version"}, dir, environ, nil, nil, false, req, req.BackgroundRAM, &output, filepath.Join(dir, stepFile), nil, "", contract.OverlayMain)
	if err != nil {
		return "", false
	}
	line, _, _ := bytes.Cut(output.tail, []byte("\n"))
	fields := strings.Fields(string(line))
	switch {
	case tool == "npm" && len(fields) == 1:
		version, upstream = fields[0], true
	case len(fields) >= 2 && (fields[0] == tool || strings.HasPrefix(fields[0], tool+"-")):
		version, upstream = fields[1], fields[0] == tool
	}
	if !packageManagerVersion.MatchString(version) {
		return "", false
	}
	return version, upstream
}

func (l installerLock) needsVersionProbe() bool {
	return l.rollingCutoffs || l.tool == "npm" && l.format == 3 || l.tool == "uv" && l.format > pinnedUVLockFormat ||
		l.tool == "pixi" && l.format > pinnedPixiLockFormat
}

func (c *Cache) preflightInstaller(ctx context.Context, exe, dir string, environ map[string]string, req contract.EnvRequest, lock installerLock) (func() string, error) {
	version := sync.OnceValues(func() (string, bool) {
		return c.installerVersion(ctx, exe, dir, environ, req, lock.tool)
	})
	if lock.needsVersionProbe() {
		if v, upstream := version(); upstream {
			if err := lock.preflight(v); err != nil {
				return nil, err
			}
		}
	}
	return func() string {
		v, _ := version()
		return v
	}, nil
}

func (l installerLock) preflight(version string) error {
	switch {
	case l.tool == "uv" && version == pinnedUVVersion && l.format > pinnedUVLockFormat,
		l.tool == "pixi" && version == pinnedPixiVersion && l.format > pinnedPixiLockFormat,
		l.rollingCutoffs && semver.Compare("v"+version, "v"+uvRollingCutoffVersion) < 0,
		l.tool == "npm" && l.format == 3 && semver.Major("v"+version) != "" && semver.Compare("v"+version, "v7.0.0") < 0:
		return l.failure(version, nil)
	}
	return nil
}
