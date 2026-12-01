package authoring

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
	"mycelium/internal/filestore"
	"mycelium/internal/myce"
)

type Profile struct {
	myce.Spec   `yaml:",inline"`
	Source      filestore.Source `yaml:"source"`
	Check       []string         `yaml:"check"`
	MemoryClass string           `yaml:"memory_class,omitempty"`
	Adapter     bool             `yaml:"-"`
	Native      *myce.Extension  `yaml:"-"`
}

var advancedNoted sync.Map

// FoldAdvanced applies the MY-54 advanced section to an authored spec
// and notes deprecated top-level placement on stderr, once per source.
// Top-level placement is accepted for one release.
func FoldAdvanced(source string, s *myce.Spec) error {
	deprecated, err := s.FoldAdvanced()
	if err != nil {
		return err
	}
	if len(deprecated) > 0 {
		if _, seen := advancedNoted.LoadOrStore(source, true); !seen {
			fmt.Fprintf(os.Stderr, "myce: %s: top-level %s is deprecated; move it under advanced: (accepted for one release, MY-54)\n", source, strings.Join(deprecated, ", "))
		}
	}
	return nil
}

type InvalidProfile struct{ Message string }

func (e *InvalidProfile) Error() string { return e.Message }

func invalidProfile(message string) error { return &InvalidProfile{Message: message} }

func ReadProfile(name string) (Profile, string, []byte, error) {
	var p Profile
	cwd, err := os.Getwd()
	if err != nil {
		return p, "", nil, err
	}
	path := name
	if !strings.ContainsAny(name, "/\\") && !strings.HasSuffix(name, ".yaml") && !strings.HasSuffix(name, ".yml") {
		path = filepath.Join(".mycelium", "profiles", name+".yaml")
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return p, "", nil, err
	}
	root := filepath.Dir(path)
	if filepath.Base(root) == "profiles" && filepath.Base(filepath.Dir(root)) == ".mycelium" {
		root = filepath.Dir(filepath.Dir(root))
	} else {
		root = cwd
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return p, "", nil, invalidProfile("profile_invalid: " + myce.PathReadError("profile", "submitter", name, "submitter-working-directory", "", err).Error())
	}
	if len(data) > 1<<20 {
		return p, "", nil, invalidProfile("profile_invalid: profile exceeds 1 MiB")
	}
	d := yaml.NewDecoder(bytes.NewReader(data))
	d.KnownFields(true)
	if err = d.Decode(&p); err != nil {
		return p, "", nil, invalidProfile("profile_invalid: invalid profile YAML")
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return p, "", nil, invalidProfile("profile_invalid: expected one YAML profile")
	}
	if err = FoldAdvanced(path, &p.Spec); err != nil {
		return p, "", nil, invalidProfile("profile_invalid: " + err.Error())
	}
	if len(p.Check) > 0 && p.Check[0] == "" || len(p.Run.Command) == 0 || p.Project == "" {
		return p, "", nil, invalidProfile("profile_invalid: declare run.command and project; check, class, needs and targets are optional")
	}
	if p.Class == "" && p.Priority == "" {
		p.Class = "experiment"
	}
	if reflect.ValueOf(p.Needs).IsZero() {
		p.Needs = DefaultNeeds()
	}
	if p.Run.AsksForDocker() {
		return p, "", nil, invalidProfile("profile_invalid: " + myce.ErrDockerRetired.Error())
	}
	if p.Extension != "" || p.Kind != "" || p.Program != nil || p.Execution != nil || p.Run.Workdir != "" || len(p.Run.Sidecars) > 0 || len(p.Files) > 0 || p.SubmissionKey != "" {
		return p, "", nil, invalidProfile("profile_invalid: profile uses plain commands in an isolated source folder")
	}
	if p.MemoryClass != "" && p.MemoryClass != "per_item" {
		return p, "", nil, invalidProfile("profile_invalid: memory_class must be per_item or omitted")
	}
	return p, root, data, nil
}

func Digest(value any) string {
	b, _ := json.Marshal(value)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func (p Profile) PlacementAdvisories() []string {
	var variants []myce.ExtensionVariant
	if p.Native != nil {
		variants = p.Native.Variants
	}
	return myce.PlacementAdvisories(p.Spec, p.RequirementReasons, variants...)
}
