package myce

import (
	"errors"
	"log"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

const plainNativeIsolationReason = "plain native job defaults to unsandboxed in v1; set isolation: sandboxed to opt in"

// The ci mode is sandboxed plus an attempt-private HOME and, where the
// platform's base profile leaves them visible, denied home, removable/network
// volumes and the NAS root (#1298). Workers advertise it separately so an older
// worker never runs a ci job with only the weaker sandboxed profile.
const (
	nativeIsolationCI     = "ci"
	nativeCICapability    = "native_isolation_ci"
	legacyIsolationReason = "legacy extension registration; author a new version with isolation: sandboxed to opt in"
)

// ValidateNativeIsolation is shared by authoring and submission boundaries.
func ValidateNativeIsolation(mode, reason string) error {
	if mode != "" && mode != "sandboxed" && mode != nativeIsolationCI && mode != "unsandboxed" {
		return errors.New("isolation must be sandboxed, ci or unsandboxed")
	}
	if mode == "unsandboxed" && strings.TrimSpace(reason) == "" {
		return errors.New("isolation: unsandboxed requires a nonempty reason")
	}
	if mode == "" && reason != "" {
		return errors.New("reason requires an explicit isolation mode")
	}
	return nil
}

func (e Extension) unsandboxedReason() string {
	if e.Isolation == "unsandboxed" {
		return e.Reason
	}
	if e.Isolation == "" && !e.SandboxDefault {
		return legacyIsolationReason
	}
	return ""
}

// Frozen registrations, never a caller's job override, own extension policy.
// Placement evaluates one candidate; queued status may describe alternatives.
func nativeUnsandboxedReasons(j *Job) []string {
	if j.Spec.ephemeral() {
		return nil
	}
	var reasons []string
	if j.Spec.extensionJob() {
		for _, e := range j.Extensions {
			if j.State != "queued" && j.Extension != nil && j.Extension.Digest != e.Digest {
				continue
			}
			if reason := e.unsandboxedReason(); reason != "" {
				reasons = append(reasons, reason)
			}
		}
	} else if j.Spec.Isolation == "unsandboxed" {
		reasons = append(reasons, j.Spec.Reason)
	} else if j.Spec.Isolation == "" {
		reasons = append(reasons, plainNativeIsolationReason)
	}
	slices.Sort(reasons)
	return slices.Compact(reasons)
}

func nativeUnsandboxed(j *Job) bool { return len(nativeUnsandboxedReasons(j)) > 0 }

// Placement evaluates every queued candidate registration; a started attempt
// follows its selected one.
func nativeCIRequired(j *Job) bool {
	if j.Spec.ephemeral() {
		return true
	}
	if !j.Spec.extensionJob() {
		return j.Spec.Isolation == nativeIsolationCI
	}
	for _, e := range j.Extensions {
		if j.State != "queued" && j.Extension != nil && j.Extension.Digest != e.Digest {
			continue
		}
		if e.Isolation == nativeIsolationCI {
			return true
		}
	}
	return false
}

func jobNativeIsolationStatus(j *Job) string {
	// Observation projection removes the executable and frozen registrations.
	// Its retained diagnostic is authoritative even when empty (sandboxed);
	// absence of a redacted declaration is not a plain-native default.
	if len(j.Spec.Run.Command) == 0 && j.Spec.Execution == nil && len(j.Extensions) == 0 {
		return j.Isolation
	}
	if reasons := nativeUnsandboxedReasons(j); len(reasons) > 0 {
		return "unsandboxed: " + strings.Join(reasons, "; ")
	}
	// Observation captures may already have removed the frozen payload.
	return j.Isolation
}

// Reuse the durable attempt store to avoid a warning for every sidecar,
// launch retry or recovery. This observation never authorizes execution.
func (s *workerStore) warnNativeIsolation(j *Job) error {
	status := jobNativeIsolationStatus(j)
	if status == "" || s.state.IsolationWarning != nil && *s.state.IsolationWarning == (Execution{ID: j.ID, Attempt: j.Attempt}) {
		return nil
	}
	previous := s.state.IsolationWarning
	s.state.IsolationWarning = &Execution{ID: j.ID, Attempt: j.Attempt}
	if err := s.save(); err != nil {
		s.state.IsolationWarning = previous
		return err
	}
	log.Printf("WARNING job %s attempt %d %q", j.ID, j.Attempt, status)
	return nil
}

// Bypass only the kernel sandbox. Managed workdir containment remains a launch
// invariant, and the worker's credentials stay unreadable (#1309), even when
// the payload otherwise has ordinary worker-user host permissions.
func (w Worker) isolateNativeAttempt(j *Job, namespace *nativeNamespace, cmd *exec.Cmd, spool, work string, env map[string]string, ports []string, main bool) error {
	if !nativeUnsandboxed(j) {
		w.nativeCI = nativeCIRequired(j)
		w.nativeEphemeral = j.Spec.ephemeral()
		return namespace.isolate(w, cmd, spool, work, env, ports, j.Spec.Needs.Network, main)
	}
	root, err := filepath.EvalSymlinks(work)
	if err != nil {
		return nativeIsolationRefusal("native_isolation_work_root", err)
	}
	dir, err := filepath.EvalSymlinks(cmd.Dir)
	if err != nil {
		return nativeIsolationRefusal("native_isolation_workdir", err)
	}
	if rel, err := filepath.Rel(root, dir); err != nil || rel != "." && !filepath.IsLocal(rel) {
		return reject("native_workdir_containment", nil)
	}
	return w.withholdNativeCredentials(cmd, spool, work, env)
}
