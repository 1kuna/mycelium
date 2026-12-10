package env

import (
	"fmt"
	"net/url"
	"path"
	"regexp"
	"strings"

	"mycelium/v7/contract"
)

var (
	publicPython       = regexp.MustCompile(`^[0-9]+\.[0-9]+(\.[0-9]+)?$`)
	wheelFilename      = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._+!-]*\.whl$`)
	githubReleaseWheel = regexp.MustCompile(`^/[^/]+/[^/]+/releases/download/[^/]+/[^/]+\.whl$`)
	wheelDigest        = regexp.MustCompile(`^[a-fA-F0-9]{64}$`)
)

type directWheel struct {
	source, filename, digest string
}

// The queue identifies recipes worth asking uv about. The worker alone
// admits distributions, using uv's machine-readable resolution.
func publicPythonCandidate(r contract.EnvironmentRecipe) bool {
	if (r.Backend != "" && r.Backend != "uv") || !publicPython.MatchString(r.Python) ||
		len(r.Assets) != 0 || len(r.Build) != 0 || r.Binary != "" {
		return false
	}
	switch path.Base(r.LockFile) {
	case "requirements.txt":
		raw := r.Files["requirements.txt"]
		return len(r.Files) == 1 && len(raw) != 0 && publicRequirements(string(raw))
	case "uv.lock", "pyproject.toml":
		return len(r.Files) == 2 && len(r.Files["uv.lock"]) != 0 && len(r.Files["pyproject.toml"]) != 0
	}
	return false
}

// Requirements options can redirect resolution, including through another
// requirements or constraints file. Public resolution accepts requirement
// entries and their hash continuations. Other options stay attempt-local.
func publicRequirements(raw string) bool {
	continued := false
	for line := range strings.SplitSeq(strings.TrimPrefix(raw, "\uFEFF"), "\n") {
		line = strings.TrimSpace(line)
		hash := strings.HasPrefix(line, "--hash=") || strings.HasPrefix(line, "--hash ") || strings.HasPrefix(line, "--hash\t")
		if strings.HasPrefix(line, "-") && !(continued && hash) {
			return false
		}
		continued = strings.HasSuffix(line, "\\") && !strings.HasPrefix(line, "#")
	}
	return true
}

func publicWheel(source, digest string) (directWheel, error) {
	digest = strings.ToLower(digest)
	u := publicArtifactURL(source, false)
	if u != nil && wheelDigest.MatchString(digest) {
		name := path.Base(u.Path)
		if wheelFilename.MatchString(name) && !strings.HasSuffix(u.Path, "/") {
			return directWheel{source: source, filename: name, digest: digest}, nil
		}
	}
	return directWheel{}, fmt.Errorf("%w: resolution contains an unapproved wheel source or missing SHA-256", contract.ErrPublicEnvironment)
}

// Release asset redirects carry short-lived signatures. Only accept those
// query strings from an upstream redirect, never as a user-supplied pin.
func publicArtifactURL(raw string, redirect bool) *url.URL {
	if u := publicPythonURL(raw); u != nil {
		return u
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Fragment != "" {
		return nil
	}
	switch u.Host {
	case "github.com":
		if u.RawQuery == "" && !u.ForceQuery && githubReleaseWheel.MatchString(u.Path) {
			return u
		}
	case "objects.githubusercontent.com", "release-assets.githubusercontent.com":
		if redirect || u.RawQuery == "" && !u.ForceQuery {
			return u
		}
	}
	return nil
}

func publicPythonURL(raw string) *url.URL {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil
	}
	switch u.Host {
	case "pypi.org", "files.pythonhosted.org", "download.pytorch.org", "download-r2.pytorch.org":
		return u
	}
	return nil
}
