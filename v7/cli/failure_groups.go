package cli

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"mycelium/v7/contract"
)

const overflowBytes = 1500

type failureGroup struct {
	cause string
	count int
	names []string
	logID string
}

type failureGroups map[string]*failureGroup

func (groups failureGroups) add(w contract.WaitState, key string, logsOff bool) {
	cause := "without a readable result"
	if w.State != "" {
		cause = displayState(w.State)
		if w.ExitCode != nil && *w.ExitCode != 0 {
			cause += fmt.Sprintf(" with exit code %d", *w.ExitCode)
		}
		reason := oneLine(reportLog(withoutExitReason(w.Reason, w.ExitCode)))
		cause = clauses(". ", cause, reason)
	}
	group := groups[cause]
	if group == nil {
		group = &failureGroup{cause: cause}
		groups[cause] = group
	}
	group.count++
	if len(group.names) < 3 {
		name := w.ID
		if key != "" {
			name = key + " (" + w.ID + ")"
		}
		group.names = append(group.names, name)
	}
	if group.logID == "" && w.State == contract.StateFailed && !logsOff && w.Logs != "none" {
		group.logID = w.ID
	}
}

func (groups failureGroups) report(parent string, limit int) string {
	if len(groups) == 0 {
		return ""
	}
	var ordered []*failureGroup
	for _, group := range groups {
		ordered = append(ordered, group)
	}
	// When space runs out, show the unusual causes first.
	slices.SortFunc(ordered, func(a, b *failureGroup) int {
		if a.count != b.count {
			return a.count - b.count
		}
		return strings.Compare(a.cause, b.cause)
	})
	all := " (all: myce status --history)"
	if parent != "" {
		all = " (all: myce status --json " + parent + ")"
	}
	var lines []string
	size, omitted := 0, 0
	for _, group := range ordered {
		names := strings.Join(group.names, " ")
		if group.count > len(group.names) {
			names += " …"
		}
		cause := group.cause
		if len(cause) > 240 {
			cause = strings.ToValidUTF8(cause[:240], "") + "…"
		}
		line := fmt.Sprintf("%d more %s: %s", group.count, cause, names)
		if group.count > len(group.names) {
			line += all
		}
		if group.logID != "" {
			line += "; read one with myce logs " + group.logID
		}
		if size+len(line)+1+len(all)+48 > limit {
			omitted += group.count
			continue
		}
		size += len(line) + 1
		lines = append(lines, line)
	}
	if omitted > 0 {
		lines = append(lines, fmt.Sprintf("%d more results%s", omitted, all))
	}
	return strings.Join(lines, "\n")
}

func withoutExitReason(reason string, code *int) string {
	if code == nil || *code == 0 {
		return reason
	}
	generic := "the command exited with code " + strconv.Itoa(*code)
	if reason == generic {
		return ""
	}
	return strings.TrimPrefix(reason, generic+". ")
}
