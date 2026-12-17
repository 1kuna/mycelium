package files

import (
	"context"
	"fmt"
	"maps"
	"path"
	"slices"

	"mycelium/v7/contract"
)

// CheckInputs validates input declarations and checks NAS files
// visible to the queue. Worker staging repeats the checks and verifies the
// bytes, including the members of a manifest file.
func CheckInputs(root string) func(context.Context, contract.Spec) []error {
	return func(ctx context.Context, s contract.Spec) []error {
		var findings []error
		for _, name := range slices.Sorted(maps.Keys(s.SharedInputs)) {
			if ctx.Err() != nil {
				return append(findings, ctx.Err())
			}
			in := s.SharedInputs[name]
			field := "shared_inputs." + name
			report := func(code, detail string) {
				findings = append(findings, &contract.APIError{Status: 400, Code: code, Field: field,
					Message: fmt.Sprintf("shared input %q: %s", name, detail)})
			}
			check := func(rel string, ref contract.FileRef) {
				if !validRef(ref) {
					report("input_invalid", fmt.Sprintf("%q needs a valid size and SHA-256", rel))
				}
				if root == "" || rel == "" {
					return
				}
				f, err := openNAS(root, rel)
				if err != nil {
					cause, _ := CauseOf(err)
					if code := cause.LaunchFaultCode(); code != "" {
						report(code, cause.Reason)
					}
					return
				}
				defer f.Close()
				if info, err := f.Stat(); err == nil && validRef(ref) && info.Size() != ref.SizeBytes {
					report("input_integrity", fmt.Sprintf("NAS path %q does not match its declared size", rel))
				}
			}
			validNAS := in.NAS == "" || cleanName(in.NAS)
			if !validNAS {
				report("input_invalid", "NAS path must be relative to the NAS root")
			}
			ref := contract.FileRef{SHA256: in.SHA256, SizeBytes: in.SizeBytes}
			switch {
			case len(in.Manifest) > 0:
				for _, member := range slices.Sorted(maps.Keys(in.Manifest)) {
					if !cleanName(member) {
						report("input_invalid", fmt.Sprintf("manifest member %q needs a clean relative path", member))
						continue
					}
					if validNAS {
						check(path.Join(in.NAS, member), in.Manifest[member])
					}
				}
			case in.ManifestFile != "":
				if !cleanName(in.ManifestFile) {
					report("input_invalid", "manifest file must be relative to the NAS root")
				} else {
					check(in.ManifestFile, ref)
				}
			default:
				if in.Archive != "" && ((in.Archive != "tar" && in.Archive != "tar.gz") || in.UnpackedBytes <= 0) {
					report("input_invalid", "archive must be tar or tar.gz with a positive unpacked_bytes")
				}
				if validNAS {
					check(in.NAS, ref)
				}
			}
		}
		for _, name := range slices.Sorted(maps.Keys(s.ModelSnapshots)) {
			m := s.ModelSnapshots[name]
			if err := validateModel(m); err != nil {
				cause, _ := CauseOf(err)
				findings = append(findings, &contract.APIError{Status: 400, Code: cause.LaunchFaultCode(),
					Field: "model_snapshots." + name, Message: fmt.Sprintf("model snapshot %q: %s", name, cause.Reason)})
			}
		}
		return findings
	}
}
