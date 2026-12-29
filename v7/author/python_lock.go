package author

import (
	"fmt"
	"path"
	"regexp"
	"strings"
)

var namedRequirements = regexp.MustCompile(`^requirements(?:[-_.][a-z0-9._-]+)?\.(?:txt|lock)$`)

func requirementsAlias(name string) bool {
	base := strings.ToLower(path.Base(name))
	return path.Base(name) != "requirements.txt" && namedRequirements.MatchString(base)
}

var requirementInclude = regexp.MustCompile(`^(?:-[rc]|--(?:requirement|constraint)(?:[= \t]|$))`)
var requirementContinuation = regexp.MustCompile(`\\\r?\n`)

func checkRequirements(name string, data []byte) error {
	for _, line := range strings.Split(requirementContinuation.ReplaceAllString(string(data), ""), "\n") {
		if requirementInclude.MatchString(strings.TrimSpace(line)) {
			return fmt.Errorf("%s includes another requirements or constraints file. Use a self-contained requirements file or stage the included files and run the installer with --lock none", name)
		}
	}
	return nil
}
