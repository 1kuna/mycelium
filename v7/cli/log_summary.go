package cli

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

var setupLine = regexp.MustCompile(`^environment [0-9a-f]{12}: .*$`)

const summaryTailLines = 40 // ordinary test totals are recognized in this suffix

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
	redraw       bool
	clipped      bool
	short        strings.Builder
	excerpted    bool
	n, following int
	tail         [summaryTailLines]summaryLine
	failures     summaryLines
	context      summaryLines
	swift        swiftLogCounts
}

// A carriage return replaces the current line when more text arrives.
// An immediately following newline, including in the next chunk, ends it.
func (s *logSummary) add(chunk string) {
	for chunk != "" {
		i := strings.IndexAny(chunk, "\r\n")
		if i < 0 {
			i = len(chunk)
		}
		if i > 0 {
			if s.redraw {
				r, _ := utf8.DecodeRuneInString(ansi.ReplaceAllString(chunk[:i], ""))
				if unicode.IsPrint(r) {
					s.line.Reset()
					s.clipped = false
				} else if s.line.Len() < outcomeBytes {
					s.line.WriteByte('\r')
				}
				s.redraw = false
			}
			keep := min(i, outcomeBytes-s.line.Len())
			s.line.WriteString(chunk[:keep])
			s.clipped = s.clipped || keep < i
		}
		if i == len(chunk) {
			return
		}
		if chunk[i] == '\n' {
			s.endLine()
		} else {
			s.redraw = true
		}
		chunk = chunk[i+1:]
	}
}

func (s *logSummary) endLine() {
	line := reportLog(s.line.String())
	s.line.Reset()
	clipped := s.clipped
	s.clipped, s.redraw = false, false
	if setupLine.MatchString(line) || strings.HasPrefix(line, contract.NodePreparationNote) {
		return
	}
	if !s.excerpted {
		if clipped || s.short.Len()+len(line)+1 > s.limit {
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
		s.failures.push(saved, s.limit)
	case s.following > 0:
		s.following--
		s.context.push(saved, s.limit)
	}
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
	var chosen summaryLines
	used := make(map[int]bool)
	keep := func(line summaryLine) {
		if !used[line.n] && chosen.keep(line, s.limit) {
			used[line.n] = true
		}
	}
	failures := s.failures.lines
	if len(failures) > 0 {
		keep(failures[len(failures)-1])
	}
	keep(s.tail[(s.n-1)%len(s.tail)])
	for _, line := range slices.Backward(failures) {
		keep(line)
	}
	for _, line := range slices.Backward(s.context.lines) {
		keep(line)
	}
	for i := s.n - 1; i >= max(tailStart, s.n-12); i-- {
		keep(s.tail[i%len(s.tail)])
	}
	sort.Slice(chosen.lines, func(i, j int) bool { return chosen.lines[i].n < chosen.lines[j].n })
	var out []string
	next := 0
	for _, line := range chosen.lines {
		if s.failed && line.n > next {
			out = append(out, fmt.Sprintf("… %d more lines", line.n-next))
		}
		out = append(out, line.text)
		next = line.n + 1
	}
	if s.failed && s.n > next {
		out = append(out, fmt.Sprintf("… %d more lines", s.n-next))
	}
	return strings.Join(out, "\n"), counts, true
}

type summaryLines struct {
	lines []summaryLine
	bytes int
}

func (s *summaryLines) push(line summaryLine, limit int) {
	line.text = strings.ToValidUTF8(line.text[:min(400, len(line.text))], "")
	s.lines = append(s.lines, line)
	for s.bytes += len(line.text) + 1; s.bytes > limit; s.lines = s.lines[1:] {
		s.bytes -= len(s.lines[0].text) + 1
	}
}

func (s *summaryLines) keep(line summaryLine, limit int) bool {
	// Reserve a gap before each displayed line and one at the end.
	const gap = len("… 9999999999999999999 more lines\n")
	room := limit - s.bytes - 2*gap - 1
	if room <= 0 {
		return false
	}
	if n := min(400, room); n < len(line.text) {
		if len(s.lines) > 0 && room < 400 {
			return false
		}
		line.text = strings.ToValidUTF8(line.text[:n], "")
	}
	s.lines = append(s.lines, line)
	s.bytes += len(line.text) + gap + 1
	return true
}
