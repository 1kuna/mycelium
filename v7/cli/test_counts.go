package cli

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var (
	xctestCount       = regexp.MustCompile(`^Executed ([0-9]+) tests?,`)
	swiftTestingCount = regexp.MustCompile(`^(?:[✔✘] )?Test run with ([0-9]+) tests? (?:passed|failed|in )`)
	positiveCount     = regexp.MustCompile(`(?i)\b[1-9][0-9]* (passed|failed|failures?|errors?)\b|^(ℹ|#) (tests|pass|fail) [1-9][0-9]*\b|^Ran [1-9][0-9]* tests?\b`)
	emptyTestRun      = regexp.MustCompile(`(?i)^no tests ran\b|^Ran 0 tests?\b|^(ℹ|#) tests 0\b|^test result: \w+\. 0 passed; 0 failed;`)
)

func testCounts(lines []string) string {
	xctest, swiftTesting := swiftCounts(lines)
	return testCountsWithSwift(lines, xctest, swiftTesting)
}

func testCountsWithSwift(lines []string, xctest, swiftTesting runnerCount) string {
	var totals []string
	hasTests := xctest.count > 0 || swiftTesting.count > 0
	for _, line := range lines[max(0, len(lines)-40):] {
		line = strings.Trim(line, "= \t")
		if xctestCount.MatchString(line) || swiftTestingCount.MatchString(line) {
			continue
		}
		if (countLine.MatchString(line) || emptyTestRun.MatchString(line)) && !failLine.MatchString(line) {
			totals = append(totals, line)
			hasTests = hasTests || positiveCount.MatchString(line)
		}
	}
	if hasTests {
		totals = slices.DeleteFunc(totals, emptyTestRun.MatchString)
	}
	totals = slices.Compact(totals)
	if swift := swiftCountLine(xctest, swiftTesting, hasTests); swift != "" {
		totals = append(totals, swift)
	}
	return strings.Join(totals, "; ")
}

type runnerCount struct {
	count int
	runs  int
	last  string
}

func swiftCounts(lines []string) (runnerCount, runnerCount) {
	var swift swiftLogCounts
	for _, line := range lines {
		swift.add(line)
	}
	return swift.totals()
}

type swiftLogCounts struct {
	xctest, testing, fallback runnerCount
	allTests                  bool
}

func (s *swiftLogCounts) add(line string) {
	line = strings.TrimSpace(line)
	if match := xctestCount.FindStringSubmatch(line); match != nil {
		count, err := strconv.Atoi(match[1])
		if err == nil {
			if count > 0 || s.fallback.count == 0 {
				s.fallback = runnerCount{count, 1, line}
			}
			if s.allTests {
				s.xctest.count += count
				s.xctest.runs++
				s.xctest.last = line
			}
		}
	}
	if match := swiftTestingCount.FindStringSubmatch(line); match != nil {
		if count, err := strconv.Atoi(match[1]); err == nil {
			s.testing.count += count
			s.testing.runs++
			s.testing.last = line
		}
	}
	// XCTest repeats the bundle total in its enclosing "All tests" suite.
	s.allTests = strings.HasPrefix(line, "Test Suite 'All tests' passed") ||
		strings.HasPrefix(line, "Test Suite 'All tests' failed")
}

func (s swiftLogCounts) totals() (runnerCount, runnerCount) {
	if s.xctest.runs == 0 {
		return s.fallback, s.testing
	}
	return s.xctest, s.testing
}

func swiftCountLine(xctest, swiftTesting runnerCount, hasTests bool) string {
	switch {
	case xctest.count > 0 && swiftTesting.count > 0:
		return fmt.Sprintf("%d tests (%d XCTest, %d Swift Testing)", xctest.count+swiftTesting.count, xctest.count, swiftTesting.count)
	case xctest.count > 0:
		if xctest.runs == 1 {
			return xctest.last
		}
		return fmt.Sprintf("%d XCTest tests", xctest.count)
	case swiftTesting.count > 0:
		if swiftTesting.runs == 1 {
			return swiftTesting.last
		}
		return fmt.Sprintf("%d Swift Testing tests", swiftTesting.count)
	case !hasTests:
		return cmpOr(swiftTesting.last, xctest.last)
	default:
		return ""
	}
}
