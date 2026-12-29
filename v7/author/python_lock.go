package author

import (
	"cmp"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/pelletier/go-toml/v2"
)

func projectLockBytes(root, name string) ([]byte, error) {
	project, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	defer project.Close()
	return readLockFile(project, filepath.FromSlash(name))
}

func pythonRequirement(data []byte) string {
	type metadata struct {
		Python string `toml:"requires-python"`
	}
	var doc struct {
		Python  string `toml:"requires-python"`
		Project metadata
	}
	if toml.Unmarshal(data, &doc) != nil {
		return ""
	}
	return cmp.Or(doc.Project.Python, doc.Python)
}

func pythonRequirements(rule string) []span {
	allowed := []span{{lo: version{3}, hi: version{4}}}
	for _, match := range comparator.FindAllStringSubmatch(rule, -1) {
		v, parts := parseVersion(match[2])
		if parts == 0 {
			continue
		}
		wildcard := strings.HasSuffix(match[2], ".*")
		end := after(v, 3)
		if wildcard {
			end = after(v, parts)
		}
		var constraint []span
		switch match[1] {
		case ">=":
			constraint = []span{{v, newest}}
		case ">":
			constraint = []span{{end, newest}}
		case "<=":
			constraint = []span{{hi: end}}
		case "<":
			constraint = []span{{hi: v}}
		case "~=":
			constraint = []span{{v, after(v, max(parts-1, 1))}}
		case "!=":
			constraint = []span{{hi: v}, {end, newest}}
		default:
			constraint = []span{{v, end}}
		}
		var intersection []span
		for _, a := range allowed {
			for _, b := range constraint {
				if next := a.and(b); next.has(next.lo) {
					intersection = append(intersection, next)
				}
			}
		}
		allowed = intersection
	}
	return allowed
}

func pythonForRequirement(rule string, preferLower bool) string {
	allowed := pythonRequirements(rule)
	preferred, _ := parseVersion(defaultPython)
	preferredUpper := after(preferred, 2)
	// When the metadata only sets an upper bound, try the newest
	// allowed minor up to the default instead of starting at 3.0.
	for _, s := range allowed {
		if !preferLower && s.has(preferred) && slices.Compare(preferredUpper[:], s.hi[:]) <= 0 {
			return defaultPython
		}
	}
	for _, s := range allowed {
		v := s.lo
		if v == (version{3}) {
			v = preferred
			if !s.has(v) {
				v = s.hi
				if v[2] > 0 {
					v[2]--
				} else {
					v[1]--
				}
			}
		}
		if s.has(v) {
			upper := after(v, 2)
			if v[2] != 0 || slices.Compare(upper[:], s.hi[:]) > 0 {
				return fmt.Sprintf("%d.%d.%d", v[0], v[1], v[2])
			}
			return fmt.Sprintf("%d.%d", v[0], v[1])
		}
	}
	return ""
}

func requirementsAlias(name string) bool {
	name = strings.ToLower(path.Base(name))
	switch name {
	case "requirements.txt", "cargo.lock", "yarn.lock", "poetry.lock", "gemfile.lock", "uv.lock", "pixi.lock", "pdm.lock", "bun.lock", "deno.lock", "composer.lock":
		return false
	}
	ext := path.Ext(name)
	return ext == ".txt" || ext == ".lock"
}

func requirementsName(name string) bool {
	stem := strings.TrimSuffix(strings.ToLower(path.Base(name)), path.Ext(strings.ToLower(name)))
	return stem == "requirements" || strings.HasPrefix(stem, "requirements-") || strings.HasPrefix(stem, "requirements_")
}

var requirementContinuations = regexp.MustCompile(`\\
?
`)

var requirementLine = regexp.MustCompile(`^[[:alnum:]][[:alnum:]._-]*(?:\[[[:alnum:]._, -]+\])?(?:[ \t]*(?:===?|!=|~=|>=?|<=?|@)[ \t]*\S.*)?(?:[ \t]*;.*)?$`)

func checkRequirements(name string, data []byte) error {
	conventional := requirementsName(name)
	pinned := false
	for _, raw := range strings.Split(requirementContinuations.ReplaceAllString(string(data), ""), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		option, _, _ := strings.Cut(line, "=")
		fields := strings.Fields(option)
		if len(fields) != 0 {
			option = fields[0]
		}
		if option == "--requirement" || option == "--constraint" ||
			strings.HasPrefix(option, "-r") && !strings.HasPrefix(option, "--") ||
			strings.HasPrefix(option, "-c") && !strings.HasPrefix(option, "--") {
			return fmt.Errorf("%s includes another requirements or constraints file. Use a self-contained requirements file or run the installer with --lock none", name)
		}
		if conventional || strings.HasPrefix(line, "-") {
			continue
		}
		line, _, _ = strings.Cut(line, " #")
		if !requirementLine.MatchString(strings.TrimSpace(line)) {
			return fmt.Errorf("%s does not look like a Python requirements file", name)
		}
		pinned = pinned || strings.ContainsAny(line, "[=<>!~@")
	}
	if !conventional && !pinned {
		return fmt.Errorf("%s does not look like a Python requirements file", name)
	}
	return nil
}

func commandRequirements(root, dir, tool string, command []string) string {
	family, _ := commandRuntime(tool)
	if family != "python" && lockedBy[tool] != "python" && tool != "uv" && tool != "pip" && tool != "pip3" {
		return ""
	}
	for i, arg := range command[1:] {
		flag, value, attached := strings.Cut(arg, "=")
		named := flag == "-r" || flag == "--requirement"
		if named && !attached {
			if i+2 >= len(command) {
				continue
			}
			value = command[i+2]
		} else if !named {
			value = arg
			if strings.HasPrefix(arg, "-r") && len(arg) > 2 {
				named, value = true, arg[2:]
			}
		}
		if !(requirementsAlias(value) || named && path.Base(value) == "requirements.txt") || filepath.IsAbs(value) {
			continue
		}
		name := path.Join(dir, value)
		if !inputName(name) {
			continue
		}
		if data, err := projectLockBytes(root, name); err == nil &&
			(requirementsName(name) || named || checkRequirements(name, data) == nil) {
			return name
		}
	}
	return ""
}
