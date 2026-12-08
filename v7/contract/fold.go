package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// FoldAdvanced moves the advanced section onto the flat fields (MY-54) and
// lowers advanced.pin, with r6.77's rules: a field set in both places with
// different values, a second pin kind, a pin beside a legacy selector of the
// same kind, or a pin reason that is not "architecture: WHY" or
// "data_residency: WHY" is refused. beside holds requirement reasons a
// read-only request sends next to the spec. Folding twice is harmless.
func (s *Spec) FoldAdvanced(beside map[string]string) error {
	a := s.Advanced
	s.Advanced = nil
	if a == nil {
		return nil
	}
	flat, nested := reflect.ValueOf(s).Elem(), reflect.ValueOf(a).Elem()
	for i := range nested.NumField() {
		f, value := nested.Type().Field(i), nested.Field(i)
		if f.Name == "Pin" || f.Name == "Exclusive" || value.IsZero() {
			continue
		}
		dest := flat.FieldByName(f.Name)
		if !dest.IsZero() && !reflect.DeepEqual(dest.Interface(), value.Interface()) {
			key, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			return foldErr("job_spec_invalid", key, key+" is set at top level and under advanced with different values; keep only advanced."+key)
		}
		dest.Set(value)
	}
	switch a.Exclusive {
	case "":
	case "device":
		s.ExclusiveDevice = true
	default: // r6.77 refuses exclusive: host as well
		return foldErr("job_spec_invalid", "exclusive", "advanced.exclusive must be device")
	}
	if a.Pin == nil {
		return nil
	}
	p := *a.Pin
	var key, value string
	for _, kv := range [][2]string{{"host", p.Host}, {"device", p.Device}, {"target", p.Target}} {
		if kv[1] == "" {
			continue
		}
		if key != "" {
			key = "several"
			break
		}
		key, value = kv[0], kv[1]
	}
	category, detail, _ := strings.Cut(strings.TrimSpace(p.Reason), ":")
	listed := key == "host" && len(s.AllowedMachines)+len(s.ExcludedMachines) > 0 ||
		key == "device" && s.Needs.GPU != nil && len(s.Needs.GPU.Devices) > 0 ||
		key == "target" && len(s.Targets) > 0
	switch {
	case key == "" || key == "several":
		return foldErr("job_placement_invalid", "pin", "advanced.pin names exactly one of host, device or target")
	case strings.TrimSpace(detail) == "" || category != "architecture" && category != "data_residency":
		return foldErr("job_placement_invalid", "pin", `advanced.pin.reason starts with "architecture:" or "data_residency:" and says why`)
	case s.RequirementReasons[key] != "" || beside[key] != "" || listed:
		return foldErr("job_placement_invalid", "pin", "advanced.pin."+key+" cannot be combined with a legacy selector or requirement_reasons."+key+"; keep only the pin")
	}
	switch key {
	case "host":
		s.AllowedMachines = []string{value}
	case "device":
		g := GPUSelection{}
		if s.Needs.GPU != nil {
			g = *s.Needs.GPU
		}
		g.Devices = []string{value}
		s.Needs.GPU = &g
	case "target":
		parts := strings.Split(value, "/")
		if len(parts) > 3 || parts[0] == "" {
			return foldErr("job_placement_invalid", "pin", "advanced.pin.target is os/arch/platform, for example linux/amd64/cuda")
		}
		parts = append(parts, "", "")
		s.Targets = []ExecutionTarget{{OS: parts[0], Arch: parts[1], Platform: parts[2]}}
	}
	s.RequirementReasons = maps.Clone(s.RequirementReasons)
	if s.RequirementReasons == nil {
		s.RequirementReasons = map[string]string{}
	}
	s.RequirementReasons[key] = p.Reason
	return nil
}

func foldErr(code, field, msg string) error {
	return &APIError{Status: 400, Code: code, Field: field, Message: msg}
}

// ---- Input cache keys -------------------------------------------------------

// The per-machine input cache is keyed by content identity: "files/SHA256"
// for one verified file, "trees/ID" for an unpacked archive, a manifest tree
// or a model snapshot. The worker's stager lays its cache out by these keys
// and reports them in Checkin.Cached; core derives the same keys for queued
// work (JobView.Inputs, CheckinReply.Needed).

// FileKey is the cache key of one verified file.
func FileKey(ref FileRef) string { return "files/" + ref.SHA256 }

// SharedInputKey is the cache key of one shared input.
func SharedInputKey(in SharedInput) string {
	switch {
	case len(in.Manifest) > 0:
		return "trees/" + ManifestID(in.Manifest)
	case in.ManifestFile != "":
		return "trees/" + identity("manifest", in.SHA256)
	case in.Archive != "":
		return "trees/" + identity("archive", in.Archive, in.SHA256)
	}
	return "files/" + in.SHA256
}

// ModelKey is the cache key of one model snapshot: repository, revision and
// the selected files.
func ModelKey(m ModelSnapshot) string {
	selected := slices.Sorted(slices.Values(m.Files))
	return "trees/" + identity(append([]string{"model", m.Repo, m.Revision}, selected...)...)
}

// ManifestID is a tree's content identity: its sorted names and refs.
func ManifestID(m FileManifest) string {
	parts := []string{"tree"}
	for _, name := range slices.Sorted(maps.Keys(m)) {
		parts = append(parts, name+" "+m[name].SHA256+" "+strconv.FormatInt(m[name].SizeBytes, 10))
	}
	return identity(parts...)
}

// InputKeys lists the cache keys of a job's inputs, sorted and unique.
func InputKeys(files FileManifest, shared map[string]SharedInput, models map[string]ModelSnapshot) []string {
	var keys []string
	for _, ref := range files {
		keys = append(keys, FileKey(ref))
	}
	for _, in := range shared {
		keys = append(keys, SharedInputKey(in))
	}
	for _, m := range models {
		keys = append(keys, ModelKey(m))
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

func identity(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\n")))
	return hex.EncodeToString(sum[:])
}
