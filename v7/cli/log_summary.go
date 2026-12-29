package cli

import (
	"context"
	"regexp"
	"strings"
	"unicode/utf8"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

var setupLine = regexp.MustCompile(`^environment [0-9a-f]{12}: .*$`)

const (
	summaryTailLines  = 40 // ordinary test totals are recognized in this suffix
	summaryErrorLines = 24
)

type summaryLine struct {
	n    int
	text string
}

// Scan the last attempt a page at a time. Keep complete short output, and
// a bounded set of failure lines, their context and the recent end otherwise.
func jobLog(ctx context.Context, c *client.Client, id string, limit int, failed bool) (text, counts string, excerpted bool, err error) {
	var cursor int64
	attempt := -1
	s := logSummary{limit: limit, failed: failed}
	err = drainLogs(ctx, c, id, &cursor, func(l contract.Log) error {
		if l.Attempt != attempt {
			attempt = l.Attempt
			s = logSummary{limit: limit, failed: failed}
		}
		s.add(l.Text)
		return nil
	})
	if err != nil {
		return "", "", false, err
	}
	if s.line.Len() > 0 || s.clipped {
		s.endLine()
	}
	text, counts, excerpted = s.finish()
	return
}

type logSummary struct {
	limit        int
	failed       bool
	line         strings.Builder
	clipped      bool
	short        strings.Builder
	excerpted    bool
	n, following int
	tail         [summaryTailLines]summaryLine
	errors       [summaryErrorLines]summaryLine
	errorCount   int
	swift        swiftLogCounts
}

func (s *logSummary) add(chunk string) {
	for chunk != "" {
		part, rest, ended := strings.Cut(chunk, "\n")
		keep := min(len(part), outcomeBytes-s.line.Len())
		s.line.WriteString(part[:keep])
		s.clipped = s.clipped || keep < len(part)
		if ended {
			s.endLine()
		}
		chunk = rest
	}
}

func (s *logSummary) endLine() {
	line := reportLog(s.line.String())
	s.line.Reset()
	clipped := s.clipped
	s.clipped = false
	if setupLine.MatchString(line) {
		return
	}
	if !s.excerpted {
		if clipped || s.short.Len()+len(line) > s.limit {
			s.excerpted = true
			s.short.Reset()
		} else {
			s.short.WriteString(line)
			s.short.WriteByte('\n')
		}
	}
	s.swift.add(line)
	keep := min(len(line), max(s.limit, 400))
	for keep < len(line) && keep > 0 && !utf8.RuneStart(line[keep]) {
		keep--
	}
	saved := summaryLine{s.n, strings.Clone(line[:keep])}
	s.tail[s.n%len(s.tail)] = saved
	s.n++
	if !s.failed {
		return
	}
	switch {
	case failLine.MatchString(line), missingInput(line) != "", missingModule.MatchString(line):
		s.following = 3
	case s.following > 0:
		s.following--
	default:
		return
	}
	s.errors[s.errorCount%len(s.errors)] = saved
	s.errorCount++
}

func (s *logSummary) finish() (text, counts string, excerpted bool) {
	tailStart := max(0, s.n-len(s.tail))
	lines := make([]string, 0, min(s.n, len(s.tail)))
	for i := tailStart; i < s.n; i++ {
		lines = append(lines, s.tail[i%len(s.tail)].text)
	}
	xctest, swift := s.swift.totals()
	counts = testCountsWithSwift(lines, xctest, swift)
	if !s.excerpted {
		return s.short.String(), counts, false
	}
	var excerpt strings.Builder
	for i := max(0, s.errorCount-len(s.errors)); i < s.errorCount; i++ {
		line := s.errors[i%len(s.errors)]
		if line.n < tailStart {
			excerpt.WriteString(line.text)
			excerpt.WriteByte('\n')
		}
	}
	excerpt.WriteString(strings.Join(lines, "\n"))
	return excerpt.String(), counts, true
}
