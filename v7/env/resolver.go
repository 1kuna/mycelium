package env

import (
	"errors"
	"regexp"
	"slices"
	"strings"

	"mycelium/v7/contract"
)

// unsolvable is an installer's own verdict on the packages, with its reason.
// The reason names packages, so it stays out of the status of a job that
// keeps its logs on the worker.
type unsolvable struct {
	detail, why string
	err         error
}

func (e *unsolvable) Error() string { return e.err.Error() }
func (e *unsolvable) Unwrap() error { return e.err }

// ResolverReason is why the packages can't be installed, in the installer's
// words, or "".
func ResolverReason(err error) string {
	var verdict *unsolvable
	if !errors.As(err, &verdict) {
		return ""
	}
	return verdict.why
}

var (
	// uv exits 1 with this heading once it has read the indexes, and 2 for a
	// request that failed. A nested heading is about a source package's build.
	uvNoSolution   = regexp.MustCompile(`(?m)^  × No solution found when resolving dependencies:[ \t]*\r?\n((?:  .*\S.*(?:\n|\z))+)`)
	uvOtherPython  = regexp.MustCompile(`(?m)^error: (The requested interpreter resolved to Python .* is incompatible with the project's Python requirement: .*)$`)
	npmCode        = regexp.MustCompile(`(?m)^npm (?:error|ERR!) code (E[A-Z]+)\s*$`)
	npmOutOfSync   = regexp.MustCompile(`(?m)^npm (?:error|ERR!) ((?:Missing: .* from lock file|Invalid: lock file's .* does not satisfy .*))$`)
	npmNoVersion   = regexp.MustCompile(`(?m)^npm (?:error|ERR!) notarget (No matching version found for .*)$`)
	npmConflict    = regexp.MustCompile(`(?m)^npm (?:error|ERR!) Could not resolve dependency:\s*\nnpm (?:error|ERR!) (.*)$`)
	npmPlatform    = regexp.MustCompile(`(?m)^npm (?:error|ERR!) (?:notsup )?(Unsupported platform for .*)$`)
	pixiStaleLock  = regexp.MustCompile(`the lock ?file is not up-to-date with requested environment: \S+`)
	pixiNoPlatform = regexp.MustCompile(`(?s)unsupported-platform .*?(The workspace does not support .*? on this machine)`)

	boxDrawing = regexp.MustCompile(`(?m)^[ \t]*(?:[×│] |[├╰]─▶ (?:  × )?)?[ \t]*`)
	anyURL     = regexp.MustCompile(`[a-z+]+://\S+`)
)

// resolverVerdict reads a completed installer's output for its verdict on the
// packages: they can't be solved anywhere, or not on this machine's platform.
// It is nil for everything that can pass by itself.
func resolverVerdict(code int, output []byte) *unsolvable {
	raw := string(output)
	say := func(detail, why string) *unsolvable {
		why = anyURL.ReplaceAllString(strings.TrimRight(why, ". "), "[URL]")
		if len(why) > 600 {
			why = strings.ToValidUTF8(why[:600], "") + "…"
		}
		return &unsolvable{detail: detail, why: why}
	}
	if at := uvNoSolution.FindStringSubmatchIndex(raw); at != nil && code == 1 {
		why, hints := unwrapped(raw[at[2]:at[3]]), unwrapped(raw[at[3]:])
		// An index that refused the request, or was never asked, may still
		// have the package.
		if strings.Contains(hints, "An index URL") || strings.Contains(hints, "network was disabled") {
			return nil
		}
		has := func(phrase string) bool { return strings.Contains(why, phrase) }
		switch {
		// Another machine can have wheels, or a marker can leave the package out.
		case has("wheels with a matching"), has("has no usable wheels"):
			return say(contract.BuildDiagnosticPlatform, why)
		case !slices.ContainsFunc([]string{"does not satisfy Python", "there is no version of", "there are no versions of",
			"was not found in the package registry", "Because you require"}, has):
			return nil
		case has("platform_"), has("_platform"), has("os_name"):
			return say(contract.BuildDiagnosticPlatform, why)
		}
		return say(contract.BuildDiagnosticUnsolvable, why)
	}
	if m := uvOtherPython.FindStringSubmatch(raw); m != nil {
		return say(contract.BuildDiagnosticUnsolvable, m[1])
	}
	if m := npmOutOfSync.FindStringSubmatch(raw); m != nil {
		return say(contract.BuildDiagnosticUnsolvable, "package.json and package-lock.json are not in sync. "+m[1])
	}
	if m := npmCode.FindStringSubmatch(raw); m != nil {
		for _, known := range []struct {
			code, detail string
			why          *regexp.Regexp
		}{
			{"ETARGET", contract.BuildDiagnosticUnsolvable, npmNoVersion},
			{"ERESOLVE", contract.BuildDiagnosticUnsolvable, npmConflict},
			{"EBADPLATFORM", contract.BuildDiagnosticPlatform, npmPlatform},
		} {
			if m[1] == known.code {
				if why := known.why.FindStringSubmatch(raw); why != nil {
					return say(known.detail, "npm "+known.code+": "+why[1])
				}
			}
		}
		return nil
	}
	text := unwrapped(raw)
	if why := pixiStaleLock.FindString(text); why != "" {
		return say(contract.BuildDiagnosticUnsolvable, why)
	}
	if m := pixiNoPlatform.FindStringSubmatch(text); m != nil {
		return say(contract.BuildDiagnosticPlatform, m[1])
	}
	return nil
}

// unwrapped joins the lines uv and Pixi wrap at display width.
func unwrapped(text string) string {
	text = boxDrawing.ReplaceAllString(strings.ReplaceAll(text, "\r\n", "\n"), "")
	return strings.Join(strings.Fields(strings.ReplaceAll(text, "-\n", "-")), " ")
}

// Only report a verdict on completed installs whose output identifies a
// project problem. Transport and host failures can still succeed on retry.
func nodeInstallerVerdict(output []byte) *unsolvable {
	text := string(output)
	switch {
	case strings.Contains(text, "ERR_PNPM_OUTDATED_LOCKFILE"), strings.Contains(text, "YN0028:"):
		return &unsolvable{detail: contract.BuildDiagnosticUnsolvable, why: "the package manifest and lock are out of sync"}
	case strings.Contains(text, "ELIFECYCLE"), strings.Contains(text, "YN0009:"):
		return &unsolvable{detail: contract.BuildDiagnosticUnsolvable, why: "an install script failed. If it needs project files, use --lock none and the project's own installer"}
	default:
		return nil
	}
}
