package env

import (
	"context"
	"fmt"
	"net/url"
	"path"
	"path/filepath"
	"strconv"
	"strings"

	"mycelium/v7/contract"
)

const projectWheelHost = "myce.invalid"

// ProjectWheelCache holds private images and build scratch outside the
// public image tree. The worker masks this entire root for other attempts.
func ProjectWheelCache(root string) string {
	return filepath.Join(root, "project-wheels")
}

// InProjectWheels reports whether p is in the project wheels below root, which
// jobs don't see, and whether it belongs to one environment there. A job that
// borrows that one sees it by its name.
func InProjectWheels(root, p string) (in, environment bool) {
	rest, in := strings.CutPrefix(p+"/", ProjectWheelCache(root)+"/")
	kind, key, _ := strings.Cut(rest, "/")
	return in, in && kind == envsDir && strings.Trim(key, "/") != ""
}

func (c *Cache) prepareLockedWheels(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	r := req.Recipe
	if err := wheelRecipeFindings(r); err != nil {
		return contract.Activation{}, invalidRecipe(err)
	}
	refs, err := ProjectWheelFiles(r.LockFile, r.Files)
	if err != nil {
		return contract.Activation{}, invalidRecipe(err)
	}
	if (len(refs) > 0) != (r.WheelProject != "") {
		return contract.Activation{}, invalidRecipe(invalid("job_environment_invalid", "wheel plan has no matching project scope"))
	}
	if !c.SupportsWheelImages() {
		return contract.Activation{}, contract.ErrPublicViewUnavailable
	}
	cache := c.public
	if r.WheelProject != "" {
		cache = c.project
	}
	req.Recipe.Key = publicRecipeKey(r)
	return cache.preparePublic(ctx, req)
}

func wheelRecipeFindings(r contract.EnvironmentRecipe) error {
	if len(r.Files) != 1 || !publicPython.MatchString(r.Python) || len(r.Assets) != 0 || len(r.Build) != 0 || r.Binary != "" {
		return invalid("job_environment_invalid", "pylock.toml requires only the wheel lock and an explicit Python version")
	}
	return nil
}

// ProjectWheelFiles validates an authored pylock and returns the queue
// artifacts it names. Unrelated lock formats use their existing checks.
func ProjectWheelFiles(lock string, files map[string][]byte) ([]contract.FileRef, error) {
	if path.Base(lock) != wheelPlanFile {
		return nil, nil
	}
	plan, err := parseWheelPlan(files[wheelPlanFile], true, false)
	if err != nil {
		return nil, invalid("job_environment_invalid", err.Error())
	}
	var refs []contract.FileRef
	for _, item := range plan.wheels {
		if wheel := item.wheel; wheel.size > 0 {
			refs = append(refs, contract.FileRef{SHA256: wheel.digest, SizeBytes: wheel.size})
		}
	}
	return refs, nil
}

// This URL syntax identifies a queue artifact. It is rewritten before
// installation and is never resolved as a network destination.
func projectWheel(u *url.URL, digest string) (directWheel, error) {
	sizeText, filename, ok := strings.Cut(strings.TrimPrefix(u.Path, "/wheels/"), "/")
	size, err := strconv.ParseInt(sizeText, 10, 63)
	if !strings.HasPrefix(u.Path, "/wheels/") || !ok || err != nil || size <= 0 ||
		strconv.FormatInt(size, 10) != sizeText || !wheelFilename.MatchString(filename) ||
		u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return directWheel{}, fmt.Errorf("%w: invalid project wheel reference", contract.ErrPublicEnvironment)
	}
	return directWheel{filename: filename, digest: digest, size: size}, nil
}
