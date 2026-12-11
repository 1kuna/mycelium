package env

import (
	"errors"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"mycelium/v7/contract"
)

// The supervisor streams installer output and the build keeps only its tail.
// Discard a leading partial line so a cut cannot expose part of a URL or
// credential that the redactor would recognize in the complete line.
const installerOutputLimit = 4096

type installerOutput struct {
	tail      []byte
	truncated bool
}

func (o *installerOutput) Write(p []byte) (int, error) {
	n := len(p)
	if drop := len(o.tail) + n - installerOutputLimit; drop > 0 {
		o.truncated = true
		if drop < len(o.tail) {
			o.tail = o.tail[:copy(o.tail, o.tail[drop:])]
		} else {
			p, o.tail = p[drop-len(o.tail):], o.tail[:0]
		}
	}
	o.tail = append(o.tail, p...)
	return n, nil
}

func (o *installerOutput) String() string {
	s := string(o.tail)
	if o.truncated {
		_, s, _ = strings.Cut(s, "\n")
	}
	return s
}

var (
	diagnosticURL   = regexp.MustCompile("(?i)[a-z][a-z0-9+.-]*://[^\\s<>\"'`]+")
	diagnosticPath  = regexp.MustCompile("(^|[\\s<>\"'`=(])(/[^\\s<>\"'`]+)")
	diagnosticAuth  = regexp.MustCompile(`(?im)\b(?:(?:proxy-)?authorization|password|passwd|(?:access[-_ ]|api[-_ ]?|auth[-_ ])?token|api[-_ ]?key|client[-_ ]secret)\s*[:=][^\r\n]*|\b(?:bearer|basic)[ \t]+[a-z0-9+/._=-]{8,}`)
	diagnosticColor = regexp.MustCompile(`\x1b\[[0-?]*[ -/]*[@-~]`)
)

func buildDiagnostic(operation, detail string) string {
	detail = diagnosticColor.ReplaceAllString(detail, "")
	detail = strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == '\t' || !unicode.IsControl(r) {
			return r
		}
		return -1
	}, detail)
	detail = diagnosticURL.ReplaceAllString(detail, "[URL]")
	detail = diagnosticPath.ReplaceAllString(detail, "${1}[path]")
	detail = diagnosticAuth.ReplaceAllString(detail, "[redacted]")
	detail = strings.Join(strings.Fields(detail), " ")
	if detail == "" {
		return operation
	}
	result := operation + ": " + detail
	if len(result) > installerOutputLimit {
		end := installerOutputLimit - len("…")
		for !utf8.RuneStart(result[end]) {
			end--
		}
		result = result[:end] + "…"
	}
	return result
}

func isolatedBuildFailure(code, reason string, err error) error {
	return &contract.CauseError{Cause: contract.Cause{Operation: "environment", Class: "host", Code: code, Reason: reason}, Err: err}
}

func isolationSetupFailure(operation string, err error) error {
	return isolatedBuildFailure(contract.CauseIsolatedBuildUnavailable, buildDiagnostic(operation, err.Error()), err)
}

func isolatedInstallerFailure(command string, err error, output string, files map[string][]byte) error {
	operation, code := "uv "+command, contract.CauseEnvironmentBuildFailed
	var exit *buildStepExit
	if !errors.As(err, &exit) || exit.exit.Cause != nil && !exit.exit.OOM {
		// The runtime identifies faults it owns separately from the
		// package manager's exit. Keep the normal retry for installer errors.
		code, operation = contract.CauseIsolatedBuildUnavailable, "launch isolated "+operation
	}
	detail := diagnosticURL.ReplaceAllString(err.Error()+"\n"+diagnosticColor.ReplaceAllString(output, ""), "[URL]")
	detail = redactBuildCredentials(detail, files)
	return isolatedBuildFailure(code, buildDiagnostic(operation, detail), err)
}

// uv or a build backend can print an index credential outside the URL it
// came from. Remove credentials supplied in recipe URLs from the tail too.
func redactBuildCredentials(detail string, files map[string][]byte) string {
	var secrets []string
	for _, data := range files {
		for _, raw := range diagnosticURL.FindAllString(string(data), -1) {
			u, parseErr := url.Parse(raw)
			if parseErr != nil {
				continue
			}
			if u.User != nil {
				password, _ := u.User.Password()
				secrets = append(secrets, u.User.Username(), password)
			}
			for key, values := range u.Query() {
				if key != "rev" || !fullCommit.MatchString(u.Fragment) {
					secrets = append(secrets, values...)
				}
			}
		}
	}
	var replacements []string
	for _, value := range secrets {
		if value != "" {
			replacements = append(replacements, value, url.QueryEscape(value), url.PathEscape(value))
		}
	}
	slices.SortFunc(replacements, func(a, b string) int { return len(b) - len(a) })
	pairs := make([]string, 0, 2*len(replacements))
	for _, value := range replacements {
		pairs = append(pairs, value, "[redacted]")
	}
	return strings.NewReplacer(pairs...).Replace(detail)
}
