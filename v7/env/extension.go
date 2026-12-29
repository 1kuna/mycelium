package env

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"path"
	"regexp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
)

var nameRule = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

var validPlatforms = []string{"cuda", "xpu", "metal", "cpu", "fake"}

func safe(p string) bool {
	return p != "" && !strings.ContainsAny(p, "\\:") && !path.IsAbs(p) && path.Clean(p) == p && p != "." && p != ".." && !strings.HasPrefix(p, "../")
}

// Register checks an extension for registration (POST /api/extensions) and
// returns it as stored: everything derived from its files alone, its
// extension.yaml read strictly, and its digest the SHA-256 of the files'
// JSON, so an r6.77 registration keeps its digest. Recipes carry their
// content keys.
func Register(in contract.Extension) (contract.Extension, error) {
	var x contract.Extension
	for name := range in.Files {
		if !safe(name) {
			return x, errors.New("invalid extension file path")
		}
	}
	d := yaml.NewDecoder(bytes.NewReader(in.Files["extension.yaml"]))
	d.KnownFields(true)
	var authored extensionYAML
	if err := d.Decode(&authored); err != nil {
		return x, fmt.Errorf("extension.yaml: %w", err)
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return x, errors.New("expected one extension description")
	}
	x = authored.extension()
	x.Files = in.Files
	if err := validate(x); err != nil {
		return x, err
	}
	x.Digest = hash(x.Files)
	for i := range x.Variants {
		v := &x.Variants[i]
		for name, r := range v.Environments {
			if r.Backend == "" && r.LockFile != "" {
				r.Backend = "uv"
			}
			r.Platform, r.Target = v.Target.Platform, &v.Target
			r = withExtensionFiles(r, &x)
			if r.LockFile != "" {
				names, err := LockFiles(r.Backend, r.LockFile)
				if err != nil {
					return x, err
				}
				for _, n := range names {
					if r.Files[n] == nil {
						return x, fmt.Errorf("environment %s: %s is not bundled", name, path.Join(path.Dir(r.LockFile), n))
					}
				}
			}
			r.Key = RecipeKey(r)
			v.Environments[name] = r
		}
	}
	x.SandboxDefault, x.ProductionParityRequired = true, len(x.Variants) > 1
	return x, nil
}

func validate(x contract.Extension) error {
	if x.Isolation != "" && x.Isolation != "sandboxed" && x.Isolation != "ci" && x.Isolation != "unsandboxed" {
		return errors.New("isolation must be sandboxed, ci or unsandboxed")
	}
	if x.Isolation == "unsandboxed" && strings.TrimSpace(x.Reason) == "" || x.Isolation == "" && x.Reason != "" {
		return errors.New("isolation: unsandboxed requires a reason, and a reason requires an explicit isolation mode")
	}
	seen := map[string]bool{}
	for _, o := range x.Outputs {
		if seen[o] || !safe(strings.TrimSuffix(o, "/")) {
			return errors.New("extension outputs must be unique clean relative names")
		}
		seen[o] = true
	}
	for name, ref := range x.Assets {
		if !safe(name) || len(ref.SHA256) != 64 || ref.SizeBytes < 0 {
			return errors.New("assets require clean names and SHA-256 references")
		}
	}
	if strings.Contains(x.DefaultClass, "/") {
		return errors.New("default_class cannot contain slash")
	}
	if !nameRule.MatchString(x.Name) || !nameRule.MatchString(x.Version) || x.Purpose == "" {
		return errors.New("extension requires name, version and purpose")
	}
	if len(x.Variants) == 0 {
		return validateLegacy(x)
	}
	if len(x.Run) > 0 || len(x.Platforms) > 0 || x.MemoryGB != 0 || x.HostMemoryGB != 0 || len(x.Setup) > 0 || len(x.Check) > 0 || len(x.Baselines) > 0 || len(x.PlatformBaselines) > 0 {
		return errors.New("variants are complete recipes; do not mix legacy execution fields with variants")
	}
	targets := map[contract.ExecutionTarget]bool{}
	for _, v := range x.Variants {
		t := v.Target
		if !nameRule.MatchString(t.OS) || !nameRule.MatchString(t.Arch) || !slices.Contains(validPlatforms, t.Platform) || targets[t] {
			return errors.New("variants require unique complete OS/arch/platform targets")
		}
		targets[t] = true
		n := v.Needs
		if n.Translate != "" {
			return errors.New("needs.translate belongs on a plain entry or command")
		}
		if n.CPUCores < 0 || !finite(n.MemoryGB) || !finite(n.HostMemoryGB) || n.Platform.Any || len(n.Platform.Required)+len(n.Platform.Preferred) > 0 {
			return errors.New("variant needs require finite nonnegative CPU/GPU/RAM figures; target owns platform")
		}
		if len(v.Execution.Main.Command) == 0 || v.Execution.Main.Command[0] == "" {
			return errors.New("execution.main requires argv")
		}
		refs := []string{v.Execution.Main.Environment}
		for _, s := range v.Execution.Sidecars {
			if !nameRule.MatchString(s.Name) || len(s.Command) == 0 {
				return errors.New("sidecars require a name and argv")
			}
			refs = append(refs, s.Environment)
		}
		for name := range v.Environments {
			if !nameRule.MatchString(name) {
				return errors.New("invalid environment reference name")
			}
		}
		for _, ref := range refs {
			if _, ok := v.Environments[ref]; ref != "" && !ok {
				return fmt.Errorf("unknown member environment %q", ref)
			}
		}
		if err := validateBaselines(x, v.Check, v.Baselines); err != nil {
			return err
		}
		for work, ref := range v.References {
			if _, ok := v.Baselines[work]; !ok || ref.InputShape == "" || ref.Unit == "" || !(ref.Units > 0) {
				return errors.New("reference requires a native baseline, input_shape, unit and positive units")
			}
		}
	}
	return nil
}

func validateLegacy(x contract.Extension) error {
	if len(x.Platforms) == 0 || len(x.Run) == 0 || x.Run[0] == "" {
		return errors.New("extension requires name, version, purpose, platforms and run argv")
	}
	if !finite(x.MemoryGB) || !finite(x.HostMemoryGB) {
		return errors.New("extension memory hints must be finite and nonnegative")
	}
	for _, p := range x.Platforms {
		if !slices.Contains(validPlatforms, p) {
			return fmt.Errorf("unknown extension platform %s", p)
		}
	}
	if len(x.PlatformBaselines) > 0 && len(x.Baselines) > 0 {
		return errors.New("choose baselines or platform_baselines; cross-platform fallback is not allowed")
	}
	if err := validateBaselines(x, x.Check, x.Baselines); err != nil {
		return err
	}
	for p, b := range x.PlatformBaselines {
		if !slices.Contains(x.Platforms, p) || len(b) == 0 {
			return errors.New("platform baselines require a supported platform and native work references")
		}
		if err := validateBaselines(x, x.Check, b); err != nil {
			return err
		}
	}
	return nil
}

// validateBaselines: a check compares the work's output for a bundled input
// with a bundled native output, exactly or within measured variation.
func validateBaselines(x contract.Extension, check []string, baselines map[string]contract.ExtensionBaseline) error {
	for k, b := range baselines {
		if k != "extension:"+x.Name || !safe(b.Input) || !safe(b.Output) || b.Native == "" || b.Variation == "" || !finite(b.Absolute) || !finite(b.Relative) {
			return errors.New("baseline requires handled work, bundled input/output, native provenance and measured variation")
		}
		if b.Measure != "exact" && b.Measure != "numeric" {
			return errors.New("baseline measure must be exact or numeric")
		}
		if b.Measure == "exact" && (b.Absolute != 0 || b.Relative != 0) {
			return errors.New("exact comparison cannot declare numeric tolerance")
		}
		if len(check) == 0 || check[0] == "" {
			return errors.New("baseline requires check argv")
		}
		if _, ok := x.Files[b.Input]; !ok {
			return errors.New("baseline input and native output must be bundled")
		}
		if _, ok := x.Files[b.Output]; !ok {
			return errors.New("baseline input and native output must be bundled")
		}
	}
	return nil
}

func finite(v float64) bool { return v >= 0 && !math.IsInf(v, 0) && !math.IsNaN(v) }
