package env

import (
	"crypto/sha256"
	"fmt"
	"iter"
	"net/url"
	"path"
	"regexp"
	"strings"

	"mycelium/v7/contract"

	"github.com/pelletier/go-toml/v2"
)

var (
	publicPython       = regexp.MustCompile(`^[0-9]+\.[0-9]+(\.[0-9]+)?$`)
	pinnedRequirement  = regexp.MustCompile(`^([a-zA-Z0-9][a-zA-Z0-9._-]*)(\[[a-zA-Z0-9,._-]+\])?\s*==\s*[a-zA-Z0-9][a-zA-Z0-9.!+_-]*(\s*;[^@/\\-]*[a-zA-Z0-9'"_ )])?(\s+--hash=sha256:[a-fA-F0-9]{64})*$`)
	wheelFilename      = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._+!-]*\.whl$`)
	githubReleaseWheel = regexp.MustCompile(`^/[^/]+/[^/]+/releases/download/[^/]+/[^/]+\.whl$`)
	wheelDigest        = regexp.MustCompile(`^[a-fA-F0-9]{64}$`)
)

type directWheel struct {
	source, filename, digest string
	size                     int64  // positive for a project wheel
	pixi                     bool   // serialize a cold download across private Pixi installs
	local                    string // a wheel built here, already on this disk
}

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

// uv accepts LF, CRLF and bare CR as line endings, including in comments.
var requirementNewlines = strings.NewReplacer("\r\n", "\n", "\r", "\n")

// Match a comment through its last character so a backslash in a comment
// cannot hide the next requirement. A URL fragment belongs to its URL.
var requirementLayout = regexp.MustCompile(`(?m)(?:^|[ \t]+)#.*$|\\\n`)

// Submission and every reuse decision see the same logical requirements.
func requirementLines(raw string) iter.Seq[string] {
	return func(yield func(string) bool) {
		lines := requirementNewlines.Replace(strings.TrimPrefix(raw, "\uFEFF"))
		lines = requirementLayout.ReplaceAllString(lines, " ")
		for line := range strings.SplitSeq(lines, "\n") {
			line = strings.TrimSpace(line)
			if line != "" && !yield(line) {
				return
			}
		}
	}
}

// UnhashedRequirements reports whether the recipe uses requirements without
// authored hashes. It is used for diagnostics, independently of installation.
func UnhashedRequirements(r *contract.EnvironmentRecipe) bool {
	if r == nil || path.Base(r.LockFile) != "requirements.txt" {
		return false
	}
	raw := r.Files["requirements.txt"]
	for line := range requirementLines(string(raw)) {
		if strings.Contains(line, "--hash") || strings.Contains(line, "--require-hashes") || strings.Contains(line, "#sha256=") {
			return false
		}
	}
	return len(raw) != 0
}

func publicRequirements(requirements string) bool { return registryRequirements(requirements, true) }

// registryRequirements accepts exact pins from public registries and no
// other installer option. Hashed also demands a digest for every pin.
func registryRequirements(requirements string, hashed bool) bool {
	for line := range requirementLines(requirements) {
		flag, value, found := strings.Cut(line, "=")
		if i := strings.IndexAny(line, " \t"); i >= 0 && (!found || i < len(flag)) {
			flag, value = line[:i], strings.TrimSpace(line[i:])
		}
		switch flag {
		case "-i", "--index-url", "--extra-index-url", "--index", "--default-index":
			if !publicRegistryURL(value) {
				return false
			}
		default:
			// Ordinary retained installs and prewarm use uv directly.
			// Require an authored digest at that boundary too.
			if !pinnedRequirement.MatchString(line) || hashed && !strings.Contains(line, "--hash=sha256:") {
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
		digest, ok := strings.CutPrefix(a.Hash, "sha256:")
		return ok && wheelDigest.MatchString(digest) && publicRegistryURL(a.URL)
	}
	for _, p := range uv.Package {
		if len(p.Source) != 1 {
			return false
		}
		if p.Name == normalizedPackage(project.Project.Name) &&
			(p.Source["virtual"] == "." || p.Source["editable"] == ".") {
			// uv sync --no-install-project excludes this exact root.
			continue
		}
		if !publicRegistryURL(p.Source["registry"]) || len(p.Wheels) == 0 ||
			p.SDist != nil && !valid(*p.SDist) {
			return false
		}
		for _, a := range p.Wheels {
			if !valid(a) || !strings.HasSuffix(a.URL, ".whl") {
				return false
			}
		}
	}
	return true
}

// publicWheelIn says whether a lock names a wheel the worker can keep.
func publicWheelIn(lock []byte) bool {
	var uv struct {
		Package []struct {
			Wheels []struct{ URL, Hash string }
		}
	}
	if toml.Unmarshal(lock, &uv) != nil {
		return false
	}
	for _, p := range uv.Package {
		for _, w := range p.Wheels {
			if _, err := publicWheel(w.URL, strings.TrimPrefix(w.Hash, "sha256:")); err == nil {
				return true
			}
		}
	}
	return false
}

func publicRegistryURL(raw string) bool { return parsePublicRegistryURL(raw) != nil }

// publicWheelFinding explains when a recipe cannot be resolved into a
// wheel-only plan. Requirements use the default registry. The offline
// uv.lock export can also select direct wheel artifacts.
func publicWheelFinding(r contract.EnvironmentRecipe) string {
	if r.Backend == "pixi" {
		return "Pixi installs privately for each attempt because packages can embed the installation path. For public wheels, specify a Python version and use uv.lock or hash-pinned requirements.txt to enable reuse"
	}
	if (r.Backend != "" && r.Backend != "uv") || !publicPython.MatchString(r.Python) {
		return "verified wheel images require uv and an explicit Python version"
	}
	if len(r.Assets) != 0 || len(r.Build) != 0 || r.Binary != "" {
		return "verified wheel images cannot use custom build steps, staged assets or a binary"
	}
	switch path.Base(r.LockFile) {
	case "requirements.txt":
		raw := r.Files["requirements.txt"]
		if len(r.Files) != 1 || len(raw) == 0 {
			return "verified requirements images need a standalone requirements.txt"
		}
		for line := range requirementLines(string(raw)) {
			if !pinnedRequirement.MatchString(line) {
				return "verified requirements images need exact registry pins without index, include or source directives"
			}
		}
		return ""
	case "uv.lock", "pyproject.toml":
		if len(r.Files) != 2 || len(r.Files["uv.lock"]) == 0 || len(r.Files["pyproject.toml"]) == 0 {
			return "verified uv.lock images need both uv.lock and pyproject.toml"
		}
		return ""
	default:
		return "the lock format does not support verified Python wheel images"
	}
}

// Keys are the names a recipe's environment can have in the cache, before a
// build of unpinned requirements names one after the wheels it picked.
func Keys(r contract.EnvironmentRecipe) []string {
	return []string{r.Key, r.ImageKey, publicRecipeKey(r)}
}

func publicRecipeKey(r contract.EnvironmentRecipe) string {
	r.PublicPackages = false
	if r.WheelProject != "" {
		return hash(struct{ Project, Recipe string }{r.WheelProject, "wheel-image-v1:" + RecipeKey(r)})
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte("public-wheel-image-v1:"+RecipeKey(r))))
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
	if u := parsePublicRegistryURL(raw); u != nil && !u.ForceQuery {
		return u
	}
	return nil
}

func parsePublicRegistryURL(raw string) *url.URL {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil
	}
	switch u.Host {
	case "pypi.org", "files.pythonhosted.org", "download.pytorch.org", "download-r2.pytorch.org":
		return u
	}
	return nil
}
