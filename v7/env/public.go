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
	publicPython      = regexp.MustCompile(`^[0-9]+\.[0-9]+(\.[0-9]+)?$`)
	pinnedRequirement = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*(\[[a-zA-Z0-9,._-]+\])?\s*==\s*[a-zA-Z0-9][a-zA-Z0-9.!+_-]*(\s*;[^@/\\-]*[a-zA-Z0-9'"_ )])?(\s+--hash=sha256:[a-fA-F0-9]{64})*$`)
)

// Public package provenance is opt-in by proof. A project lock must name
// registry packages and immutable public artifacts, apart from the root
// project that uv sync omits. Requirements can use pinned registry entries
// and public index directives. Other formats or sources stay attempt-local.
func publicPythonRecipe(r contract.EnvironmentRecipe) bool {
	if (r.Backend != "" && r.Backend != "uv") || !publicPython.MatchString(r.Python) {
		return false
	}
	if path.Base(r.LockFile) == "requirements.txt" && len(r.Files) == 1 {
		return publicRequirements(string(r.Files["requirements.txt"]))
	}
	if len(r.Files) != 2 || len(r.Files["pyproject.toml"]) == 0 {
		return false
	}
	return publicUVLock(r.Files["uv.lock"], r.Files["pyproject.toml"])
}

func publicRequirements(requirements string) bool {
	requirements = strings.NewReplacer("\\\r\n", " ", "\\\n", " ").Replace(requirements)
	for _, line := range strings.Split(requirements, "\n") {
		line = strings.TrimSpace(strings.SplitN(line, "#", 2)[0])
		if line == "" {
			continue
		}
		flag, value, found := strings.Cut(line, "=")
		if i := strings.IndexAny(line, " \t"); i >= 0 && (!found || i < len(flag)) {
			flag, value = line[:i], strings.TrimSpace(line[i:])
		}
		switch flag {
		case "-i", "--index-url", "--extra-index-url", "--index", "--default-index":
			if !publicPythonURL(value) {
				return false
			}
		default:
			if !pinnedRequirement.MatchString(line) {
				return false
			}
		}
	}
	return true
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
		return strings.HasPrefix(a.Hash, "sha256:") && publicPythonURL(a.URL)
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
		if !publicPythonURL(p.Source["registry"]) || p.SDist == nil && len(p.Wheels) == 0 ||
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

func publicPythonURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	switch u.Host {
	case "pypi.org", "files.pythonhosted.org", "download.pytorch.org", "download-r2.pytorch.org":
		return true
	}
	return false
}
