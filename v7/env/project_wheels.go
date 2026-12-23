package env

import (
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
	plan, err := parseWheelPlan(files[wheelPlanFile], true)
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
