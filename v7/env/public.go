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
	pinnedRequirement  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*(\[[a-zA-Z0-9,._-]+\])?\s*==\s*[a-zA-Z0-9][a-zA-Z0-9.!+_-]*(\s*;[^@/\\-]*[a-zA-Z0-9'"_ )])?(\s+--hash=sha256:[a-fA-F0-9]{64})*$`)
	directRequirement  = regexp.MustCompile(`^([a-zA-Z0-9][a-zA-Z0-9._-]*(?:\[[a-zA-Z0-9,._-]+\])?)\s*@\s*(\S+)(\s+;[^@/\\-]*[a-zA-Z0-9'"_ )])?$`)
	wheelFilename      = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._+!-]*\.whl$`)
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
	return publicUVLock(r.Files["uv.lock"], r.Files["pyproject.toml"]), false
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
	source, fragment, _ := strings.Cut(parts[2], "#")
	digest, hasDigest := strings.CutPrefix(fragment, "sha256=")
	u := publicPythonURL(source)
	if !hasDigest || !wheelDigest.MatchString(digest) || u == nil {
		return nil
	}
	filename := path.Base(u.Path)
	// Source archives can execute build hooks and fetch more dependencies.
	if !wheelFilename.MatchString(filename) || strings.HasSuffix(u.Path, "/") {
		return nil
	}
	return &directWheel{parts[1], source, filename, strings.ToLower(digest), parts[3]}
}

func publicUVLock(lock, manifest []byte) bool {
	var project struct {
		Project struct{ Name string }
	}
	type artifact struct{ URL, Hash string }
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
		return false
	}
	valid := func(a artifact) bool {
		return strings.HasPrefix(a.Hash, "sha256:") && publicPythonURL(a.URL) != nil
	}
	for _, p := range uv.Package {
		if len(p.Source) != 1 {
			return false
		}
		if p.Name == strings.ToLower(strings.NewReplacer("_", "-", ".", "-").Replace(project.Project.Name)) &&
			(p.Source["virtual"] == "." || p.Source["editable"] == ".") {
			// uv sync --no-install-project excludes this exact root.
			continue
		}
		if publicPythonURL(p.Source["registry"]) == nil || p.SDist == nil && len(p.Wheels) == 0 ||
			p.SDist != nil && !valid(*p.SDist) {
			return false
		}
		for _, a := range p.Wheels {
			if !valid(a) {
				return false
			}
		}
	}
	return true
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
