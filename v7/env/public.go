package env

import (
	"net/url"
	"path"
	"regexp"
	"strings"

	"github.com/pelletier/go-toml/v2"
	"mycelium/v7/contract"
)

var (
	publicPython       = regexp.MustCompile(`^[0-9]+\.[0-9]+(\.[0-9]+)?$`)
	pinnedRequirement  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*(\[[a-zA-Z0-9,._-]+\])?\s*==\s*[a-zA-Z0-9][a-zA-Z0-9.!+_-]*(\s*;[^@/\\-]*[a-zA-Z0-9'"_ )])?(\s+--hash=sha256:[a-fA-F0-9]{64})+$`)
	directRequirement  = regexp.MustCompile(`^([a-zA-Z0-9][a-zA-Z0-9._-]*(?:\[[a-zA-Z0-9,._-]+\])?)\s*@\s*(\S+)(\s+;[^@/\\-]*[a-zA-Z0-9'"_ )])?(?:\s+--hash=sha256:([a-fA-F0-9]{64}))?$`)
	wheelFilename      = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._+!-]*\.whl$`)
	githubReleaseWheel = regexp.MustCompile(`^/[^/]+/[^/]+/releases/download/[^/]+/[^/]+\.whl$`)
	wheelDigest        = regexp.MustCompile(`^[a-fA-F0-9]{64}$`)
	requirementComment = regexp.MustCompile(`(^|[ \t])#.*$`)
)

type directWheel struct {
	name, source, filename, digest, marker string
}

type publicRequirement struct {
	line  string
	wheel *directWheel
}

// Public package provenance is opt-in by proof. A project lock must name
// registry packages and immutable public artifacts, apart from the root
// project that uv sync omits. Requirements can use pinned registry entries
// and public index directives or pin public wheels by SHA-256.
// Other formats or sources stay attempt-local.
func publicPythonRecipe(r contract.EnvironmentRecipe) (registry, direct bool) {
	if (r.Backend != "" && r.Backend != "uv") || !publicPython.MatchString(r.Python) {
		return false, false
	}
	if path.Base(r.LockFile) == "requirements.txt" && len(r.Files) == 1 {
		entries, ok := publicRequirements(string(r.Files["requirements.txt"]))
		for _, entry := range entries {
			if entry.wheel != nil {
				return false, true
			}
		}
		return ok, false
	}
	if len(r.Files) != 2 || len(r.Files["pyproject.toml"]) == 0 {
		return false, false
	}
	wheels, ok := publicUVLock(r.Files["uv.lock"], r.Files["pyproject.toml"])
	return ok && len(wheels) == 0, ok && len(wheels) > 0
}

func publicRequirements(requirements string) ([]publicRequirement, bool) {
	requirements = strings.NewReplacer("\\\r\n", " ", "\\\n", " ").Replace(requirements)
	var entries []publicRequirement
	for _, line := range strings.Split(requirements, "\n") {
		line = strings.TrimSpace(requirementComment.ReplaceAllString(line, ""))
		if line == "" {
			continue
		}
		flag, value, found := strings.Cut(line, "=")
		if i := strings.IndexAny(line, " \t"); i >= 0 && (!found || i < len(flag)) {
			flag, value = line[:i], strings.TrimSpace(line[i:])
		}
		switch flag {
		case "-i", "--index-url", "--extra-index-url", "--index", "--default-index":
			if publicPythonURL(value) == nil {
				return nil, false
			}
		default:
			if wheel := parseDirectWheel(line); wheel != nil {
				entries = append(entries, publicRequirement{wheel: wheel})
				continue
			}
			if !pinnedRequirement.MatchString(line) {
				return nil, false
			}
		}
		entries = append(entries, publicRequirement{line: line})
	}
	return entries, true
}

func parseDirectWheel(line string) *directWheel {
	parts := directRequirement.FindStringSubmatch(line)
	if parts == nil {
		return nil
	}
	source, fragment, hasFragment := strings.Cut(parts[2], "#")
	digest := parts[4]
	if hasFragment {
		pin, ok := strings.CutPrefix(fragment, "sha256=")
		if !ok || digest != "" && !strings.EqualFold(pin, digest) {
			return nil
		}
		digest = pin
	}
	wheel := publicWheel(source, digest)
	if wheel != nil {
		wheel.name, wheel.marker = parts[1], parts[3]
	}
	return wheel
}

func publicWheel(source, digest string) *directWheel {
	u := publicArtifactURL(source, false)
	if u == nil || !wheelDigest.MatchString(digest) {
		return nil
	}
	filename := path.Base(u.Path)
	if !wheelFilename.MatchString(filename) || strings.HasSuffix(u.Path, "/") {
		return nil
	}
	return &directWheel{source: source, filename: filename, digest: strings.ToLower(digest)}
}

func publicUVLock(lock, manifest []byte) (map[string]directWheel, bool) {
	var project struct {
		Project struct{ Name string }
	}
	type artifact struct {
		URL, Hash string
	}
	var uv struct {
		Version int
		Package []struct {
			Name   string
			Source map[string]string
			SDist  *artifact
			Wheels []artifact
		}
	}
	if toml.Unmarshal(manifest, &project) != nil || toml.Unmarshal(lock, &uv) != nil || uv.Version != 1 || len(uv.Package) == 0 {
		return nil, false
	}
	wheels := make(map[string]directWheel)
	for _, p := range uv.Package {
		if len(p.Source) != 1 {
			return nil, false
		}
		if p.Name == strings.ToLower(strings.NewReplacer("_", "-", ".", "-").Replace(project.Project.Name)) &&
			(p.Source["virtual"] == "." || p.Source["editable"] == ".") {
			// uv sync --no-install-project excludes this exact root.
			continue
		}
		if len(p.Wheels) == 0 {
			return nil, false
		}
		if source := p.Source["url"]; source != "" {
			if p.SDist != nil || len(p.Wheels) != 1 || p.Wheels[0].URL != source {
				return nil, false
			}
			a := p.Wheels[0]
			digest, _ := strings.CutPrefix(a.Hash, "sha256:")
			wheel := publicWheel(source, digest)
			if wheel == nil || !strings.HasPrefix(a.Hash, "sha256:") {
				return nil, false
			}
			if prior, seen := wheels[source]; seen && prior != *wheel {
				return nil, false
			}
			wheels[source] = *wheel
			continue
		}
		if publicPythonURL(p.Source["registry"]) == nil {
			return nil, false
		}
		if p.SDist != nil && (!validWheelHash(p.SDist.Hash) || publicPythonURL(p.SDist.URL) == nil) {
			return nil, false
		}
		for _, a := range p.Wheels {
			u := publicPythonURL(a.URL)
			if !validWheelHash(a.Hash) || u == nil || !wheelFilename.MatchString(path.Base(u.Path)) {
				return nil, false
			}
		}
	}
	return wheels, true
}

func validWheelHash(hash string) bool {
	digest, ok := strings.CutPrefix(hash, "sha256:")
	return ok && wheelDigest.MatchString(digest)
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
