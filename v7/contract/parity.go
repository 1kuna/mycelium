package contract

import (
	"errors"
	"strings"
)

// MatchesKind reports whether an approved machine kind includes this execution
// lane. Match the granted guest OS and backend, never the host's current ID.
func (t ExecutionTarget) MatchesKind(kind string) bool {
	if t.OS == "" || t.Arch == "" || t.Platform == "" {
		return false
	}
	if strings.Contains(kind, "/") {
		parts := strings.Split(kind, "/")
		return len(parts) == 3 && (parts[0] == "*" || parts[0] == t.OS) &&
			(parts[1] == "*" || parts[1] == t.Arch) && (parts[2] == "*" || parts[2] == t.Platform)
	}
	for word := range strings.SplitSeq(kind, ",") {
		word = strings.TrimSpace(word)
		switch word {
		case "mac":
			word = "darwin"
		case "arm":
			word = "arm64"
		case "x86":
			word = "amd64"
		}
		if word != t.OS && word != t.Arch && word != t.Platform {
			return false
		}
	}
	return true
}

// BindEvidence resolves an abbreviated job ID and an omitted machine kind.
// The project is responsible for the comparison performed by its check.
func (p *ParityApproval) BindEvidence(j Job) error {
	if j.State != StateSucceeded || j.ExecutionTarget == nil {
		return errors.New("use a successful comparison job with a recorded execution target")
	}
	sameExtension := j.Extension != nil && p.Work == "extension:"+j.Extension.Name
	if j.Extension != nil && !sameExtension {
		return errors.New("the evidence ran a different extension")
	}
	if j.Spec.Project != p.Project && !(j.Spec.Project == ExtensionCheckProject && len(j.Spec.ExtensionCheck) > 0 && sameExtension) {
		return errors.New("the evidence belongs to a different project")
	}
	t := j.ExecutionTarget
	if p.Kind == "" {
		p.Kind = t.OS + "/" + t.Arch + "/" + t.Platform
	}
	if !t.MatchesKind(p.Kind) {
		return errors.New("the evidence did not run on that kind of machine")
	}
	p.Evidence = j.ID
	return nil
}

const ExtensionCheckProject = "extension-check"
