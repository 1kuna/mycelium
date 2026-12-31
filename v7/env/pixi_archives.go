package env

import (
	"context"
	"errors"
	"path"
	"regexp"
	"runtime"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/files"

	"gopkg.in/yaml.v3"
)

const condaForge = "https://conda.anaconda.org/conda-forge/"

var condaArchive = regexp.MustCompile(`^(linux-64|linux-aarch64|osx-arm64|osx-64|noarch)/[a-zA-Z0-9_.+!-]+\.(conda|tar\.bz2)$`)
var pypiArchive = regexp.MustCompile(`^https://files\.pythonhosted\.org/packages/[a-f0-9]{2}/[a-f0-9]{2}/[a-f0-9]{60}/[a-zA-Z0-9_][a-zA-Z0-9._+!-]*\.whl$`)

func (w directWheel) publicPixiArchive() bool {
	if !w.pixi {
		return false
	}
	if name, ok := strings.CutPrefix(w.source, condaForge); ok {
		return condaArchive.MatchString(name)
	}
	r, ok := pinnedTool("pixi", runtime.GOOS, runtime.GOARCH)
	return ok && w.source == r.url && w.digest == r.sha256
}

// A frozen v7 lock repeats each URL in the package record and in the
// environments selecting it. Leave platform selection and linking to Pixi.
type pixiPlan struct {
	fallback func()
	raw      string
	archives map[string]directWheel
}

func publicPixiPlan(raw []byte) (pixiPlan, bool) {
	var lock struct {
		Version      int
		Environments map[string]struct {
			Channels []struct{ URL string }
			Indexes  []string
			Packages map[string][]struct{ Conda, Pypi string }
		}
		Packages []struct{ Conda, Pypi, Sha256 string }
	}
	if yaml.Unmarshal(raw, &lock) != nil || lock.Version != 7 || len(lock.Packages) == 0 || len(lock.Environments) == 0 {
		return pixiPlan{}, false
	}
	p := pixiPlan{raw: string(raw), archives: make(map[string]directWheel)}
	for _, a := range lock.Packages {
		if !wheelDigest.MatchString(a.Sha256) || (a.Conda == "") == (a.Pypi == "") {
			return pixiPlan{}, false
		}
		src, name := a.Pypi, path.Base(a.Pypi)
		if a.Conda != "" {
			src = a.Conda
			var found bool
			name, found = strings.CutPrefix(src, condaForge)
			if !found || !condaArchive.MatchString(name) {
				return pixiPlan{}, false
			}
		} else if !pypiArchive.MatchString(src) {
			return pixiPlan{}, false
		}
		if _, duplicate := p.archives[src]; duplicate {
			return pixiPlan{}, false
		}
		p.archives[src] = directWheel{source: src, filename: name, digest: strings.ToLower(a.Sha256), pixi: true}
	}
	for _, e := range lock.Environments {
		for _, ch := range e.Channels {
			if ch.URL != condaForge {
				return pixiPlan{}, false
			}
		}
		for _, idx := range e.Indexes {
			if strings.TrimSuffix(idx, "/") != "https://pypi.org/simple" {
				return pixiPlan{}, false
			}
		}
		for _, refs := range e.Packages {
			for _, ref := range refs {
				if _, ok := p.archives[ref.Conda+ref.Pypi]; !ok {
					return pixiPlan{}, false
				}
			}
		}
	}
	return p, true
}

func (p pixiPlan) rewrite(add func(directWheel) string) ([]byte, error) {
	urls := make(map[string]string)
	lines := strings.Split(p.raw, "\n")
	for i, line := range lines {
		field, src, ok := strings.Cut(line, ": ")
		if !ok || (strings.TrimSpace(field) != "- conda" && strings.TrimSpace(field) != "- pypi") {
			continue
		}
		a, ok := p.archives[strings.TrimSpace(src)]
		if !ok {
			return nil, contract.ErrPublicEnvironment
		}
		if urls[a.source] == "" {
			urls[a.source] = add(a)
		}
		lines[i] = field + ": " + urls[a.source]
	}
	if len(urls) != len(p.archives) {
		return nil, contract.ErrPublicEnvironment
	}
	return []byte(strings.Join(lines, "\n")), nil
}

func pixiBypass(ctx context.Context, err error) bool {
	return ctx.Err() == nil && !errors.Is(err, contract.ErrPublicEnvironment) && !errors.Is(err, context.Canceled)
}

func (c *Cache) servePixi(ctx context.Context, r contract.EnvironmentRecipe, record func(string) error, fallback func()) ([]byte, *wheelServer, error) {
	plan, ok := publicPixiPlan(r.Files["pixi.lock"])
	if !ok {
		return nil, nil, nil
	}
	plan.fallback = fallback
	key := hash("pixi-archives:" + RecipeKey(r))
	if err := record(key); err == nil {
		lock, server, err := c.serveWheels(files.WithBackground(ctx), c.root, key, "", c.wheelRoom(r.BuildDisk(nil)), plan, nil, false)
		if err == nil {
			return lock, server, nil
		}
	}
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	fallback()
	return nil, nil, nil
}
